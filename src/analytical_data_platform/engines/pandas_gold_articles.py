"""Pandas engine that writes the article dimension and its CSV."""

import json
import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal

import pandas as pd

from analytical_data_platform.contracts.gold import (
    ArticleGoldLoad,
    ArticleGoldRequest,
    ArticleGoldStats,
)
from analytical_data_platform.engines.duckdb_dead_letters import (
    PHASE_GOLD,
    DeadLetter,
    replace_dead_letter_slice,
)
from analytical_data_platform.engines.duckdb_gold import (
    checksum_frame,
    read_table,
    replace_table,
    write_csv,
)
from analytical_data_platform.engines.gold_schema import (
    DIM_ARTICLE,
    DIM_ARTICLE_FIELDS,
    SILVER_ARTICLE_COLUMNS,
    SILVER_COMPANY_COLUMNS,
    UNRESOLVED_COLUMNS,
)
from analytical_data_platform.engines.pandas_gold_companies import parse_aliases
from analytical_data_platform.rules.arr import is_valid_arr
from analytical_data_platform.rules.companies import (
    AMBIGUOUS,
    MATCHED,
    UNMATCHED,
    CompanyIndex,
    CompanyRecord,
    company_id_for,
)
from analytical_data_platform.rules.dates import coerce_date, publication_parts
from analytical_data_platform.rules.enrichment import company_age, company_size

logger = logging.getLogger(__name__)
_SILVER_ARTICLES = "articles"
_SILVER_COMPANIES = "companies"


class PandasArticleGold(ArticleGoldLoad):
    """Match companies and build ``dim_article`` from silver."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def load(self, request: ArticleGoldRequest) -> ArticleGoldStats:
        loaded_at = self._clock()
        articles = read_table(
            request.silver_database_path,
            _SILVER_ARTICLES,
            SILVER_ARTICLE_COLUMNS,
        )
        companies = read_table(
            request.silver_database_path,
            _SILVER_COMPANIES,
            SILVER_COMPANY_COLUMNS,
        )
        dimension = _dimension(
            articles,
            companies,
            pipeline_id=request.pipeline_id,
            batch_id=request.batch_id,
            processed_at=loaded_at,
            accept_threshold=request.accept_threshold,
            review_threshold=request.review_threshold,
        )
        _stored, checksum = replace_table(
            request.warehouse_path,
            DIM_ARTICLE,
            dimension,
            DIM_ARTICLE_FIELDS,
            "article_id",
        )
        write_csv(
            dimension.sort_values("article_id", kind="mergesort"),
            request.export_path,
        )
        letters = _unresolved_letters(
            dimension.drop_duplicates(subset=["article_id"], keep="last"),
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            recorded_at=loaded_at,
        )
        dead_count, dead_checksum = replace_dead_letter_slice(
            request.dead_letter_path,
            phase=PHASE_GOLD,
            dataset=DIM_ARTICLE,
            records=letters,
        )
        write_csv(_unresolved_csv(letters), request.unresolved_export_path)
        valid = [
            is_valid_arr(status, amount)
            for status, amount in zip(
                dimension["revenue_parse_status"].tolist(),
                dimension["arr_usd"].tolist(),
                strict=True,
            )
        ]
        valid_count = sum(1 for flag in valid if flag)
        stats = ArticleGoldStats(
            batch_id=request.batch_id,
            pipeline_id=request.pipeline_id,
            execution_date=request.execution_date,
            warehouse_path=request.warehouse_path,
            export_path=request.export_path,
            table_checksum=checksum,
            silver_checksum=checksum_frame(articles, "article_id"),
            loaded_at=loaded_at,
            article_count=len(dimension),
            matched_count=_status_count(dimension, MATCHED),
            ambiguous_count=_status_count(dimension, AMBIGUOUS),
            unmatched_count=_status_count(dimension, UNMATCHED),
            valid_arr_count=valid_count,
            invalid_or_missing_arr_count=len(dimension) - valid_count,
            dead_letter_path=request.dead_letter_path,
            dead_letter_checksum=dead_checksum,
            dead_letter_count=dead_count,
            unresolved_export_path=request.unresolved_export_path,
        )
        logger.info(
            "gold article dimension loaded",
            extra={
                "pipeline_id": stats.pipeline_id,
                "batch_id": stats.batch_id,
                "article_count": stats.article_count,
                "matched_count": stats.matched_count,
                "ambiguous_count": stats.ambiguous_count,
                "unmatched_count": stats.unmatched_count,
            },
        )
        return stats


def _dimension(
    articles: pd.DataFrame,
    companies: pd.DataFrame,
    *,
    pipeline_id: str,
    batch_id: str,
    processed_at: datetime,
    accept_threshold: int,
    review_threshold: int,
) -> pd.DataFrame:
    index, attributes = _catalog(companies)
    matches = [
        index.match(
            name,
            accept_threshold=accept_threshold,
            review_threshold=review_threshold,
        )
        for name in articles["company_name"].tolist()
    ]
    published = [coerce_date(value) for value in articles["published_date"].tolist()]
    years = [publication_parts(value)[0] for value in published]
    ages: list[int | None] = []
    sizes: list[str | None] = []
    company_ids: list[str | None] = []
    for match, year in zip(matches, years, strict=True):
        if match.status != MATCHED or match.company_id is None:
            company_ids.append(None)
            ages.append(None)
            sizes.append(None)
            continue
        attribute = attributes.get(match.company_id, {})
        company_ids.append(match.company_id)
        ages.append(company_age(year, attribute.get("founded_year")))
        sizes.append(company_size(attribute.get("employee_count")))
    return pd.DataFrame(
        {
            "article_id": articles["article_id"].astype("string"),
            "company_id": pd.Series(company_ids, dtype="string"),
            "title": articles["title"].astype("string"),
            "summary": articles["summary"].astype("string"),
            "url": articles["url"].astype("string"),
            "published_date": published,
            "category": articles["category"].astype("string"),
            "original_category": articles["original_category"].astype("string"),
            "original_company_name": articles["company_name"].astype("string"),
            "original_revenue": articles["original_revenue"].astype("string"),
            "arr_usd": pd.to_numeric(articles["arr_usd"], errors="coerce").astype(
                "Int64"
            ),
            "revenue_currency": articles["revenue_currency"].astype("string"),
            "conversion_rate": [
                _rate(value) for value in articles["conversion_rate"].tolist()
            ],
            "revenue_parse_status": articles["revenue_parse_status"].astype("string"),
            "company_match_status": [match.status for match in matches],
            "company_match_method": [match.method for match in matches],
            "company_match_score": [match.score for match in matches],
            "company_age": pd.Series(ages, dtype="Int64"),
            "company_size_category": pd.Series(sizes, dtype="string"),
            "source_file": articles["source_file"].astype("string"),
            "source_checksum": articles["source_checksum"].astype("string"),
            "pipeline_id": pipeline_id,
            "batch_id": batch_id,
            "processed_at": [processed_at] * len(articles),
        }
    )


def _catalog(
    companies: pd.DataFrame,
) -> tuple[CompanyIndex, dict[str, Mapping[str, object]]]:
    records: list[CompanyRecord] = []
    attributes: dict[str, Mapping[str, object]] = {}
    if companies.empty:
        return CompanyIndex(()), attributes
    deduped = companies.drop_duplicates(subset=["company_id"], keep="last")
    for (
        _company_id,
        name,
        aliases,
        industry,
        founded_year,
        headquarters,
        employee_count,
        is_public,
        stock_ticker,
    ) in zip(
        deduped["company_id"].tolist(),
        deduped["company_name"].tolist(),
        deduped["aliases"].tolist(),
        deduped["industry"].tolist(),
        deduped["founded_year"].tolist(),
        deduped["headquarters"].tolist(),
        deduped["employee_count"].tolist(),
        deduped["is_public"].tolist(),
        deduped["stock_ticker"].tolist(),
        strict=True,
    ):
        resolved_id = company_id_for(str(name))
        records.append(CompanyRecord(str(name), parse_aliases(aliases)))
        attributes[resolved_id] = {
            "industry": None if _missing(industry) else industry,
            "founded_year": founded_year,
            "headquarters": None if _missing(headquarters) else headquarters,
            "employee_count": employee_count,
            "is_public": None if _missing(is_public) else bool(is_public),
            "stock_ticker": None if _missing(stock_ticker) else stock_ticker,
        }
    return CompanyIndex(tuple(records)), attributes


def _unresolved_letters(
    articles: pd.DataFrame,
    *,
    batch_id: str,
    pipeline_id: str,
    execution_date: date,
    recorded_at: datetime,
) -> list[DeadLetter]:
    if articles.empty:
        return []
    unresolved = articles.loc[
        articles["company_match_status"].isin([AMBIGUOUS, UNMATCHED])
    ]
    letters: list[DeadLetter] = []
    for (
        article_id,
        company_name,
        status,
        method,
        score,
    ) in zip(
        unresolved["article_id"].tolist(),
        unresolved["original_company_name"].tolist(),
        unresolved["company_match_status"].tolist(),
        unresolved["company_match_method"].tolist(),
        unresolved["company_match_score"].tolist(),
        strict=True,
    ):
        payload = {
            "article_id": str(article_id),
            "method": _text(method),
            "original_company_name": _text(company_name),
            "score": _score(score),
        }
        letters.append(
            DeadLetter(
                reason_code=str(status),
                entity_id=str(article_id),
                batch_id=batch_id,
                pipeline_id=pipeline_id,
                execution_date=execution_date,
                recorded_at=recorded_at,
                payload=_payload(payload),
            )
        )
    return letters


def _unresolved_csv(records: Sequence[DeadLetter]) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for record in records:
        body = json.loads(record.payload)
        rows.append(
            {
                "article_id": body["article_id"],
                "original_company_name": body["original_company_name"],
                "method": body["method"],
                "score": body["score"],
                "reason_code": record.reason_code,
            }
        )
    frame = pd.DataFrame(rows, columns=list(UNRESOLVED_COLUMNS))
    if frame.empty:
        return frame
    return frame.sort_values("article_id", kind="mergesort")


def _payload(body: Mapping[str, object]) -> str:
    return json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _text(value: object) -> str | None:
    if _missing(value):
        return None
    return str(value)


def _score(value: object) -> float | None:
    if _missing(value):
        return None
    return float(value)  # type: ignore[arg-type]


def _status_count(frame: pd.DataFrame, status: str) -> int:
    if frame.empty:
        return 0
    return int(frame["company_match_status"].eq(status).sum())


def _rate(value: object) -> Decimal | None:
    if _missing(value):
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _missing(value: object) -> bool:
    if value is None:
        return True
    try:
        missing = pd.isna(value)
    except (TypeError, ValueError):
        return False
    return bool(missing) if isinstance(missing, bool) else False
