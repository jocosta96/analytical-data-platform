"""Read and replace one gold table in the warehouse DuckDB file.

Each job writes only its own table. A load replaces that table from the
current input, so a retry does not append a second copy.
"""

import hashlib
import io
import re
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from analytical_data_platform.engines.gold_schema import (
    ARTICLE_EMBEDDINGS,
    DIM_ARTICLE,
    DIM_COMPANY,
    DIM_DATE,
    FACT_ARR,
    LATEST_ARR_SQL,
    QUARTERLY_ARR_SQL,
)
from analytical_data_platform.errors import GoldInputError

_TABLES = frozenset({DIM_COMPANY, DIM_DATE, DIM_ARTICLE, FACT_ARR, ARTICLE_EMBEDDINGS})
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_EMBEDDING_COLUMNS = (
    "article_id",
    "model_name",
    "model_version",
    "embedding_dimension",
    "embedding",
    "content_hash",
    "generated_at",
)
_READ_SQL = {
    "companies": "SELECT * FROM companies",
    "articles": "SELECT * FROM articles",
    DIM_COMPANY: "SELECT * FROM dim_company",
    DIM_DATE: "SELECT * FROM dim_date",
    DIM_ARTICLE: "SELECT * FROM dim_article",
    FACT_ARR: "SELECT * FROM fact_arr_observation",
    ARTICLE_EMBEDDINGS: "SELECT * FROM article_embeddings",
}


def read_table(
    database: Path,
    table: str,
    required: tuple[str, ...],
    *,
    read_only: bool = True,
) -> pd.DataFrame:
    """Return one table. Missing files, tables, or columns raise."""
    sql = _READ_SQL.get(table)
    if sql is None:
        raise GoldInputError(str(database), f"Unknown table {table}.")
    frame = _query(database, sql, read_only)
    missing = [column for column in required if column not in frame.columns]
    if missing:
        joined = ", ".join(missing)
        raise GoldInputError(
            str(database), f"Table {table} is missing required columns: {joined}."
        )
    return frame


def table_exists(database: Path, table: str) -> bool:
    """True when the warehouse file contains the named table."""
    if not database.is_file():
        return False
    connection = duckdb.connect(str(database), read_only=True)
    try:
        row = connection.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [table],
        ).fetchone()
    finally:
        connection.close()
    return bool(row and row[0])


def replace_table(
    database: Path,
    table: str,
    frame: pd.DataFrame,
    fields: tuple[tuple[str, pa.DataType], ...],
    key: str,
) -> tuple[pd.DataFrame, str]:
    """Replace one warehouse table. Return the stored rows and their checksum."""
    if table not in _TABLES or table == ARTICLE_EMBEDDINGS:
        raise ValueError(f"Unknown gold table {table!r}.")
    stored = _deduplicate(frame, fields, key, database)
    arrow = _arrow_table(stored, fields)
    _prepare_database(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("BEGIN TRANSACTION")
        _ensure_table(connection, table, fields, key)
        connection.register("incoming", arrow)
        connection.execute(_delete_table(table))
        connection.execute(_insert_incoming(table))
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()
    return stored, _checksum(arrow, key)


def replace_embeddings(database: Path, frame: pd.DataFrame) -> str:
    """Replace ``article_embeddings``. The embedding column is ``FLOAT[384]``."""
    _prepare_database(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("BEGIN TRANSACTION")
        _ensure_embedding_table(connection)
        connection.execute("DELETE FROM article_embeddings")
        if not frame.empty:
            arrow = _embedding_arrow(frame)
            connection.register("incoming", arrow)
            connection.execute(
                "INSERT INTO article_embeddings "
                "SELECT article_id, model_name, model_version, "
                "embedding_dimension, embedding, content_hash, generated_at "
                "FROM incoming"
            )
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()
    return _embedding_checksum(frame)


_LATEST_VIEW_DDL = "CREATE OR REPLACE VIEW latest_company_arr AS " + LATEST_ARR_SQL
_QUARTERLY_VIEW_DDL = (
    "CREATE OR REPLACE VIEW quarterly_company_arr AS " + QUARTERLY_ARR_SQL
)


def replace_arr_views(database: Path) -> None:
    """Create or replace the latest and quarterly ARR views."""
    _prepare_database(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("BEGIN TRANSACTION")
        connection.execute(_LATEST_VIEW_DDL)
        connection.execute(_QUARTERLY_VIEW_DDL)
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()


def read_view(database: Path, sql: str) -> pd.DataFrame:
    """Run one warehouse query and return the rows."""
    return _query(database, sql, True)


def write_csv(frame: pd.DataFrame, path: Path) -> str:
    """Write a CSV through a temporary file, then replace the previous export."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    _format_csv(frame).to_csv(temporary, index=False)
    temporary.replace(path)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def checksum_frame(frame: pd.DataFrame, key: str) -> str:
    """SHA-256 of one frame ordered by a business key."""
    if frame.empty or key not in frame.columns:
        return hashlib.sha256(b"").hexdigest()
    ordered = frame.sort_values(key, kind="mergesort")
    payload = ordered.to_csv(index=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _query(database: Path, sql: str, read_only: bool) -> pd.DataFrame:
    if not database.is_file():
        raise GoldInputError(str(database), "Database file does not exist.")
    connection = duckdb.connect(str(database), read_only=read_only)
    try:
        return connection.execute(sql).fetchdf()
    except duckdb.CatalogException as exc:
        raise GoldInputError(str(database), str(exc)) from exc
    finally:
        connection.close()


def _deduplicate(
    frame: pd.DataFrame,
    fields: tuple[tuple[str, pa.DataType], ...],
    key: str,
    database: Path,
) -> pd.DataFrame:
    columns = [name for name, _dtype in fields]
    aligned = frame.reindex(columns=columns)
    missing_key = aligned[key].isna() | aligned[key].astype("string").str.strip().eq("")
    if bool(missing_key.any()):
        raise GoldInputError(str(database), f"Gold rows are missing {key}.")
    return aligned.drop_duplicates(subset=[key], keep="last").reset_index(drop=True)


def _arrow_table(
    frame: pd.DataFrame, fields: tuple[tuple[str, pa.DataType], ...]
) -> pa.Table:
    schema = pa.schema([pa.field(name, dtype) for name, dtype in fields])
    if frame.empty:
        table = pa.Table.from_pylist([], schema=schema)
    else:
        table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    return table.replace_schema_metadata(None)


def _embedding_arrow(frame: pd.DataFrame) -> pa.Table:
    vectors = [_vector(value) for value in frame["embedding"].tolist()]
    generated = pd.to_datetime(frame["generated_at"], utc=True)
    table = pa.table(
        {
            "article_id": pa.array(frame["article_id"].tolist(), type=pa.string()),
            "model_name": pa.array(frame["model_name"].tolist(), type=pa.string()),
            "model_version": pa.array(
                frame["model_version"].tolist(), type=pa.string()
            ),
            "embedding_dimension": pa.array(
                frame["embedding_dimension"].tolist(), type=pa.int32()
            ),
            "embedding": pa.array(vectors, type=pa.list_(pa.float32(), 384)),
            "content_hash": pa.array(frame["content_hash"].tolist(), type=pa.string()),
            "generated_at": pa.array(
                generated.tolist(), type=pa.timestamp("us", tz="UTC")
            ),
        }
    )
    return table.replace_schema_metadata(None)


def _vector(value: object) -> list[float]:
    if hasattr(value, "tolist"):
        value = value.tolist()
    return [float(item) for item in value]  # type: ignore[union-attr]


def _prepare_database(database: Path) -> None:
    if database.exists() and not database.is_file():
        raise GoldInputError(str(database), "Warehouse path must be a file.")
    database.parent.mkdir(parents=True, exist_ok=True)


def _ensure_table(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    fields: tuple[tuple[str, pa.DataType], ...],
    key: str,
) -> None:
    expected = [name for name, _dtype in fields]
    existing = _column_names(connection, table)
    if existing and existing != expected:
        connection.execute(_drop_table(table))
    columns = ", ".join(
        f"{_quote_identifier(name)} {_sql_type(dtype)}" for name, dtype in fields
    )
    statement = (
        f"CREATE TABLE IF NOT EXISTS {_quote_identifier(table)} "
        f"({columns}, PRIMARY KEY ({_quote_identifier(key)}))"
    )
    connection.execute(statement)  # nosec B608 # nosemgrep


def _ensure_embedding_table(connection: duckdb.DuckDBPyConnection) -> None:
    existing = _column_names(connection, ARTICLE_EMBEDDINGS)
    if existing and existing != list(_EMBEDDING_COLUMNS):
        connection.execute("DROP TABLE article_embeddings")
    connection.execute(
        "CREATE TABLE IF NOT EXISTS article_embeddings ("
        "article_id VARCHAR, "
        "model_name VARCHAR, "
        "model_version VARCHAR, "
        "embedding_dimension INTEGER, "
        "embedding FLOAT[384], "
        "content_hash VARCHAR, "
        "generated_at TIMESTAMPTZ, "
        "PRIMARY KEY (article_id, model_version))"
    )


def _column_names(connection: duckdb.DuckDBPyConnection, table: str) -> list[str]:
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = ? ORDER BY ordinal_position",
        [table],
    ).fetchall()
    return [row[0] for row in rows]


def _drop_table(table: str) -> str:
    statements = {
        DIM_COMPANY: "DROP TABLE dim_company",
        DIM_DATE: "DROP TABLE dim_date",
        DIM_ARTICLE: "DROP TABLE dim_article",
        FACT_ARR: "DROP TABLE fact_arr_observation",
    }
    return statements[table]


def _delete_table(table: str) -> str:
    statements = {
        DIM_COMPANY: "DELETE FROM dim_company",
        DIM_DATE: "DELETE FROM dim_date",
        DIM_ARTICLE: "DELETE FROM dim_article",
        FACT_ARR: "DELETE FROM fact_arr_observation",
    }
    return statements[table]


def _insert_incoming(table: str) -> str:
    statements = {
        DIM_COMPANY: "INSERT INTO dim_company SELECT * FROM incoming",
        DIM_DATE: "INSERT INTO dim_date SELECT * FROM incoming",
        DIM_ARTICLE: "INSERT INTO dim_article SELECT * FROM incoming",
        FACT_ARR: "INSERT INTO fact_arr_observation SELECT * FROM incoming",
    }
    return statements[table]


def _quote_identifier(identifier: str) -> str:
    if not _IDENTIFIER_PATTERN.fullmatch(identifier):
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _sql_type(dtype: pa.DataType) -> str:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "VARCHAR"
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_int64(dtype):
        return "BIGINT"
    if pa.types.is_int32(dtype):
        return "INTEGER"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_float64(dtype) or pa.types.is_float32(dtype):
        return "DOUBLE"
    if pa.types.is_decimal(dtype):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMPTZ"
    raise TypeError(f"Unsupported gold column type {dtype}.")


def _checksum(table: pa.Table, key: str) -> str:
    ordered = table.sort_by([(key, "ascending")]) if table.num_rows else table
    sink = io.BytesIO()
    pq.write_table(ordered, sink)
    return hashlib.sha256(sink.getvalue()).hexdigest()


def _embedding_checksum(frame: pd.DataFrame) -> str:
    digest = hashlib.sha256()
    if frame.empty:
        return digest.hexdigest()
    ordered = frame.sort_values(["article_id", "model_version"], kind="mergesort")
    for article_id, model_version, content_hash, embedding in zip(
        ordered["article_id"],
        ordered["model_version"],
        ordered["content_hash"],
        ordered["embedding"],
        strict=True,
    ):
        digest.update(str(article_id).encode("utf-8"))
        digest.update(str(model_version).encode("utf-8"))
        digest.update(str(content_hash).encode("utf-8"))
        vector = _vector(embedding)
        digest.update(repr(vector).encode("utf-8"))
    return digest.hexdigest()


def _format_csv(frame: pd.DataFrame) -> pd.DataFrame:
    exported = frame.copy()
    for column in exported.columns:
        series = exported[column]
        if pd.api.types.is_datetime64_any_dtype(series):
            exported[column] = series.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return exported
