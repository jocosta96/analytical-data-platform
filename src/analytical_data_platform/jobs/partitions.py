"""Date partitions shared by the dataset jobs."""

from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path


@dataclass(frozen=True)
class BronzeRunPaths:
    """Source files and bronze files for one execution date.

    Partitions are ``dataset/YYYY/MM/DD``, matching the raw files.
    """

    articles_source: Path
    companies_source: Path
    conversion_rates_source: Path
    articles_bronze: Path
    articles_rejects: Path
    companies_bronze: Path
    companies_rejects: Path
    conversion_rates_bronze: Path
    conversion_rates_rejects: Path


def logical_date_from_ds(ds: str) -> datetime:
    """Parse Airflow ds (YYYY-MM-DD) as UTC midnight."""
    value = ds.strip()
    if value == "":
        raise ValueError("ds is required.")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"ds must be YYYY-MM-DD, got {ds!r}.") from exc
    return datetime(parsed.year, parsed.month, parsed.day, tzinfo=UTC)


def utc_today() -> datetime:
    """Today at UTC midnight."""
    now = datetime.now(UTC)
    return datetime(now.year, now.month, now.day, tzinfo=UTC)


def bronze_run_paths(data_root: Path, execution_date: date) -> BronzeRunPaths:
    """Map an Airflow execution date onto the raw and bronze folders."""
    day = Path(f"{execution_date:%Y}") / f"{execution_date:%m}" / f"{execution_date:%d}"
    flat_files = data_root / "00_raw" / "flat_files"
    bronze = data_root / "10_bronze"
    return BronzeRunPaths(
        articles_source=flat_files / "tech_news" / day / "tech_news.csv",
        companies_source=flat_files
        / "company_metadata"
        / day
        / "company_metadata.json",
        conversion_rates_source=flat_files
        / "currency_conversion_dates"
        / day
        / "conversion_rates.json",
        articles_bronze=bronze / "articles" / day / "articles.parquet",
        articles_rejects=bronze / "articles" / day / "articles_rejects.parquet",
        companies_bronze=bronze / "companies" / day / "companies.parquet",
        companies_rejects=bronze / "companies" / day / "companies_rejects.parquet",
        conversion_rates_bronze=bronze
        / "conversion_rates"
        / day
        / "conversion_rates.parquet",
        conversion_rates_rejects=bronze
        / "conversion_rates"
        / day
        / "conversion_rates_rejects.parquet",
    )


def silver_database(data_root: Path) -> Path:
    """DuckDB file that holds every silver table."""
    return data_root / "20_silver" / "silver.duckdb"


def gold_warehouse(data_root: Path) -> Path:
    """DuckDB file that holds the modeled warehouse tables."""
    return data_root / "30_gold" / "warehouse.duckdb"


def gold_export(data_root: Path, file_name: str) -> Path:
    """One CSV export under the gold export folder."""
    return data_root / "30_gold" / "exports" / file_name


def dead_letter_database(data_root: Path) -> Path:
    """DuckDB file that holds the dead-letter table, outside the medallion."""
    return data_root / "dlq" / "dead_letters.duckdb"


def company_aliases_path(data_root: Path) -> Path:
    """Curated aliases reviewed from the unresolved-name report."""
    return data_root / "reference" / "company_aliases.csv"


def unresolved_names_export(data_root: Path) -> Path:
    """FR-005 report flattened from gold unresolved-name payloads."""
    return data_root / "dlq" / "exports" / "unresolved_company_names.csv"
