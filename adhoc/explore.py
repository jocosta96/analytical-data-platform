"""Read-only SQL exploration against the gold warehouse.

``query`` runs SQL. ``similar`` embeds text and ranks ``article_embeddings``.
``similar_article`` ranks with the vector already stored for one article and
always drops that article. Neither function writes the warehouse.

Candidate SQL must be a SELECT (or WITH … SELECT) that returns ``article_id``.
Bind values with ``?`` and ``params``. To drop a source article from a text
search, filter it in that SQL (``WHERE article_id <> ?``). The first
``similar`` call loads the embedding model. Rankings use the pinned
``MODEL_REVISION`` so vectors from another model are not mixed in.
"""

from pathlib import Path

import duckdb
import pandas as pd

from analytical_data_platform.engines.pandas_gold_embeddings import ArticleEmbedder
from analytical_data_platform.rules.embeddings import MODEL_REVISION, is_valid_embedding

_EMBEDDER = ArticleEmbedder()

_ARTICLE_COLUMNS = """
    a.article_id,
    a.title,
    a.arr_usd,
    a.category,
    a.published_date,
    array_cosine_similarity(e.embedding, ?::FLOAT[384]) AS similarity
"""

_RANK_ALL = f"""
SELECT
{_ARTICLE_COLUMNS}
FROM article_embeddings AS e
INNER JOIN dim_article AS a
    ON e.article_id = a.article_id
WHERE e.model_version = ?::VARCHAR
ORDER BY similarity DESC, a.article_id
LIMIT ?
"""

_RANK_ALL_EXCEPT = f"""
SELECT
{_ARTICLE_COLUMNS}
FROM article_embeddings AS e
INNER JOIN dim_article AS a
    ON e.article_id = a.article_id
WHERE e.model_version = ?::VARCHAR
  AND e.article_id <> ?::VARCHAR
ORDER BY similarity DESC, a.article_id
LIMIT ?
"""

_RANK_SET = f"""
WITH candidates AS (
    SELECT DISTINCT article_id
    FROM (
__CANDIDATES__
    ) AS raw_candidates
)
SELECT
{_ARTICLE_COLUMNS}
FROM candidates
INNER JOIN article_embeddings AS e
    ON candidates.article_id = e.article_id
   AND e.model_version = ?::VARCHAR
INNER JOIN dim_article AS a
    ON a.article_id = e.article_id
ORDER BY similarity DESC, a.article_id
LIMIT ?
"""

_RANK_SET_EXCEPT = f"""
WITH candidates AS (
    SELECT DISTINCT article_id
    FROM (
__CANDIDATES__
    ) AS raw_candidates
)
SELECT
{_ARTICLE_COLUMNS}
FROM candidates
INNER JOIN article_embeddings AS e
    ON candidates.article_id = e.article_id
   AND e.model_version = ?::VARCHAR
INNER JOIN dim_article AS a
    ON a.article_id = e.article_id
WHERE e.article_id <> ?::VARCHAR
ORDER BY similarity DESC, a.article_id
LIMIT ?
"""

_STORED_VECTOR = """
SELECT embedding
FROM article_embeddings
WHERE article_id = ?
  AND model_version = ?
LIMIT 1
"""

_SELECT_WORDS = frozenset({"select", "with"})


def repo_root() -> Path:
    """Repository root. This file lives in ``adhoc/``."""
    return Path(__file__).resolve().parents[1]


def warehouse_path() -> Path:
    """Default gold warehouse, ``data/30_gold/warehouse.duckdb``."""
    return repo_root() / "data" / "30_gold" / "warehouse.duckdb"


def unresolved_csv_path() -> Path:
    """CSV of unresolved article company names, when the gold export wrote it."""
    return repo_root() / "data" / "dlq" / "exports" / "unresolved_company_names.csv"


def query(
    sql: str,
    params: list[object] | None = None,
    *,
    warehouse: Path | None = None,
) -> pd.DataFrame:
    """Run SQL on the read-only warehouse.

    ``params`` bind to ``?`` placeholders in order. Pass ``warehouse`` to read
    a file other than :func:`warehouse_path`.
    """
    connection = _connect(warehouse)
    try:
        return connection.execute(sql, _params(params)).df()
    finally:
        connection.close()


def similar(
    text: str,
    sql: str | None = None,
    top_k: int = 5,
    params: list[object] | None = None,
    *,
    warehouse: Path | None = None,
) -> pd.DataFrame:
    """Rank articles by cosine similarity to ``text``.

    Omit ``sql`` to rank every embedding stored for the pinned model revision.
    When ``sql`` is set, it is the candidate set and must return ``article_id``.
    This call embeds ``text``. The model loads on first use.
    """
    _require_top_k(top_k)
    vector = _embed(text)
    return _ranked(
        vector,
        sql,
        top_k,
        params,
        exclude_article_id=None,
        warehouse=warehouse,
    )


def similar_article(
    article_id: str,
    sql: str | None = None,
    top_k: int = 5,
    params: list[object] | None = None,
    *,
    warehouse: Path | None = None,
) -> pd.DataFrame:
    """Rank articles against one stored embedding.

    The query vector is the row in ``article_embeddings`` for ``article_id``
    and the pinned model revision. That article is always excluded. Optional
    ``sql`` further restricts candidates and must return ``article_id``.
    """
    _require_top_k(top_k)
    if not article_id:
        raise ValueError("article_id is required.")
    connection = _connect(warehouse)
    try:
        candidates = _candidates(connection, sql, params)
        vector = _stored_vector(connection, article_id)
        statement = _rank_sql(candidates, exclude=True)
        bound = _rank_params(
            vector,
            _params(params) if candidates is not None else [],
            top_k,
            exclude_article_id=article_id,
        )
        return connection.execute(statement, bound).df()
    finally:
        connection.close()


def _ranked(
    vector: list[float],
    sql: str | None,
    top_k: int,
    params: list[object] | None,
    exclude_article_id: str | None,
    warehouse: Path | None,
) -> pd.DataFrame:
    connection = _connect(warehouse)
    try:
        candidates = _candidates(connection, sql, params)
        statement = _rank_sql(candidates, exclude=exclude_article_id is not None)
        bound = _rank_params(
            vector,
            _params(params) if candidates is not None else [],
            top_k,
            exclude_article_id=exclude_article_id,
        )
        return connection.execute(statement, bound).df()
    finally:
        connection.close()


def _rank_params(
    vector: list[float],
    candidate_params: list[object],
    top_k: int,
    exclude_article_id: str | None,
) -> list[object]:
    bound: list[object] = [*candidate_params, vector, MODEL_REVISION]
    if exclude_article_id is not None:
        bound.append(exclude_article_id)
    bound.append(top_k)
    return bound


def _rank_sql(candidates: str | None, *, exclude: bool) -> str:
    if candidates is None:
        return _RANK_ALL_EXCEPT if exclude else _RANK_ALL
    template = _RANK_SET_EXCEPT if exclude else _RANK_SET
    return template.replace("__CANDIDATES__", candidates)


def _candidates(
    connection: duckdb.DuckDBPyConnection,
    sql: str | None,
    params: list[object] | None,
) -> str | None:
    if sql is None:
        return None
    prepared = _prepare_sql(sql)
    _require_article_id(connection, prepared, _params(params))
    return prepared


def _prepare_sql(sql: str) -> str:
    prepared = sql.strip().rstrip(";").strip()
    if not prepared:
        raise ValueError("Candidate SQL is empty.")
    word = prepared.lstrip("(").lstrip().split(None, 1)[0].lower()
    if word not in _SELECT_WORDS:
        raise ValueError("Candidate SQL must be a SELECT that returns article_id.")
    return prepared


def _require_article_id(
    connection: duckdb.DuckDBPyConnection,
    sql: str,
    params: list[object],
) -> None:
    probe = "SELECT * FROM (\n" + sql + "\n) AS candidates LIMIT 0"
    described = connection.execute(probe, params)
    names = (
        []
        if described.description is None
        else [col[0] for col in described.description]
    )
    if not any(name.lower() == "article_id" for name in names):
        raise ValueError("Candidate SQL must return a column named article_id.")


def _embed(text: str) -> list[float]:
    vectors = _EMBEDDER.embed([text])
    if len(vectors) != 1:
        raise ValueError("Query embedding is invalid.")
    return _vector(vectors[0])


def _stored_vector(
    connection: duckdb.DuckDBPyConnection,
    article_id: str,
) -> list[float]:
    row = connection.execute(_STORED_VECTOR, [article_id, MODEL_REVISION]).fetchone()
    if row is None:
        raise ValueError(
            f"No embedding for article_id {article_id!r} at model revision {MODEL_REVISION}."
        )
    return _vector(row[0])


def _vector(value: object) -> list[float]:
    items = _embedding_items(value)
    try:
        vector = [float(item) for item in items]
    except (TypeError, ValueError) as exc:
        raise ValueError("Embedding is invalid.") from exc
    if not is_valid_embedding(vector):
        raise ValueError("Embedding is invalid.")
    return vector


def _embedding_items(value: object) -> list[object]:
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise TypeError("Embedding is invalid.")
    return list(value)


def _require_top_k(top_k: int) -> None:
    if top_k < 1:
        raise ValueError("top_k must be at least 1.")


def _connect(warehouse: Path | None) -> duckdb.DuckDBPyConnection:
    path = warehouse_path() if warehouse is None else Path(warehouse)
    if not path.is_file():
        raise FileNotFoundError(
            f"Warehouse not found at {path}. Run the gold load before exploring."
        )
    return duckdb.connect(str(path), read_only=True)


def _params(params: list[object] | None) -> list[object]:
    if not params:
        return []
    return list(params)
