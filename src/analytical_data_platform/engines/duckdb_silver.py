"""Upsert one silver table into the shared silver DuckDB file.

Article and company jobs use the same database and write only their own tables.
Rows are replaced by business key and by execution date, so a rerun does not
append a second copy.
"""

import hashlib
import io
import re
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from analytical_data_platform.errors import SilverInputError

_ARTICLES = "articles"
_COMPANIES = "companies"
_TABLES = frozenset({_ARTICLES, _COMPANIES})
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def write_articles(
    database: Path,
    articles: pd.DataFrame,
    fields: tuple[tuple[str, pa.DataType], ...],
    execution_date: date,
) -> tuple[pd.DataFrame, str]:
    """Replace this run's articles. Return the stored rows and their checksum."""
    stored, checksum = _upsert(
        database, _ARTICLES, articles, fields, "article_id", execution_date
    )
    _drop_company_match_tables(database)
    return stored, checksum


def write_companies(
    database: Path,
    companies: pd.DataFrame,
    fields: tuple[tuple[str, pa.DataType], ...],
    execution_date: date,
) -> tuple[pd.DataFrame, str]:
    """Replace this run's companies. Return the stored rows and their checksum."""
    return _upsert(
        database, _COMPANIES, companies, fields, "company_id", execution_date
    )


def _upsert(
    database: Path,
    table: str,
    frame: pd.DataFrame,
    fields: tuple[tuple[str, pa.DataType], ...],
    key: str,
    execution_date: date,
) -> tuple[pd.DataFrame, str]:
    if table not in _TABLES:
        raise ValueError(f"Unknown silver table {table!r}.")
    stored = _deduplicate(frame, fields, key, database)
    arrow = _arrow_table(stored, fields)
    _prepare_database(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("BEGIN TRANSACTION")
        _ensure_table(connection, table, fields, key)
        connection.register("incoming", arrow)
        connection.execute(_delete_existing(table), [execution_date])
        connection.execute(_insert_incoming(table))
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()
    return stored, _checksum(arrow, key)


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
        raise SilverInputError(str(database), f"Silver rows are missing {key}.")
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


def _drop_company_match_tables(database: Path) -> None:
    connection = duckdb.connect(str(database))
    try:
        connection.execute("DROP TABLE IF EXISTS unmatched_companies")
        connection.execute("DROP TABLE IF EXISTS ambiguous_company_matches")
    finally:
        connection.close()


def _prepare_database(database: Path) -> None:
    if database.exists() and not database.is_file():
        raise SilverInputError(str(database), "Silver database path must be a file.")
    database.parent.mkdir(parents=True, exist_ok=True)


def _delete_existing(table: str) -> str:
    statements = {
        _ARTICLES: (
            "DELETE FROM articles WHERE execution_date = ? "
            "OR article_id IN (SELECT article_id FROM incoming)"
        ),
        _COMPANIES: (
            "DELETE FROM companies WHERE execution_date = ? "
            "OR company_id IN (SELECT company_id FROM incoming)"
        ),
    }
    return statements[table]


def _insert_incoming(table: str) -> str:
    statements = {
        _ARTICLES: "INSERT INTO articles SELECT * FROM incoming",
        _COMPANIES: "INSERT INTO companies SELECT * FROM incoming",
    }
    return statements[table]


def _quote_identifier(identifier: str) -> str:
    """Validate and double-quote a SQL identifier to prevent injection."""
    if not _IDENTIFIER_PATTERN.fullmatch(identifier):
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _ensure_table(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    fields: tuple[tuple[str, pa.DataType], ...],
    key: str,
) -> None:
    if table not in _TABLES:
        raise ValueError(f"Unknown silver table {table!r}.")
    expected = [name for name, _dtype in fields]
    if key not in expected:
        raise ValueError(f"Primary key {key!r} is missing from table fields.")

    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = ? ORDER BY ordinal_position",
        [table],
    ).fetchall()
    existing = [row[0] for row in rows]
    if existing and existing != expected:
        connection.execute(_drop_table(table))

    safe_table = _quote_identifier(table)
    safe_key = _quote_identifier(key)
    columns = ", ".join(
        f"{_quote_identifier(name)} {_sql_type(dtype)}" for name, dtype in fields
    )
    statement = (
        f"CREATE TABLE IF NOT EXISTS {safe_table} "
        f"({columns}, PRIMARY KEY ({safe_key}))"
    )
    connection.execute(statement)  # nosec B608 # noqa: S608 # nosemgrep


def _drop_table(table: str) -> str:
    statements = {
        _ARTICLES: "DROP TABLE articles",
        _COMPANIES: "DROP TABLE companies",
    }
    return statements[table]


def _sql_type(dtype: pa.DataType) -> str:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "VARCHAR"
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_int64(dtype):
        return "BIGINT"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_float64(dtype):
        return "DOUBLE"
    if pa.types.is_decimal(dtype):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMPTZ"
    raise TypeError(f"Unsupported silver column type {dtype}.")


def _checksum(table: pa.Table, key: str) -> str:
    ordered = table.sort_by([(key, "ascending")]) if table.num_rows else table
    sink = io.BytesIO()
    pq.write_table(ordered, sink)
    return hashlib.sha256(sink.getvalue()).hexdigest()
