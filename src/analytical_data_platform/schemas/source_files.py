"""Structural contracts for the raw source files."""

from dataclasses import dataclass
from typing import Literal

FieldType = Literal["string", "integer", "boolean", "string_or_null", "number"]


@dataclass(frozen=True)
class FieldSpec:
    """One field expected in a source record."""

    name: str
    value_type: FieldType | None = None
    allow_blank: bool = True
    nullable: bool = False


@dataclass(frozen=True)
class SourceSchema:
    """Expected shape of a named source file."""

    name: str
    source_format: Literal["csv", "json"]
    fields: tuple[FieldSpec, ...]
    key_field: str | None = None

    @property
    def required_columns(self) -> tuple[str, ...]:
        columns = tuple(field.name for field in self.fields)
        if self.key_field is None:
            return columns
        return (self.key_field, *columns)


ARTICLES = SourceSchema(
    name="articles",
    source_format="csv",
    fields=(
        FieldSpec("article_id", allow_blank=False),
        FieldSpec("title"),
        FieldSpec("company_name"),
        FieldSpec("published_date"),
        FieldSpec("category"),
        FieldSpec("revenue"),
        FieldSpec("summary"),
        FieldSpec("url"),
        FieldSpec("author"),
        FieldSpec("word_count"),
    ),
)

COMPANIES = SourceSchema(
    name="companies",
    source_format="json",
    key_field="company_name",
    fields=(
        FieldSpec("founded_year", value_type="integer", allow_blank=False),
        FieldSpec("headquarters", value_type="string", allow_blank=False),
        FieldSpec("employee_count", value_type="integer", allow_blank=False),
        FieldSpec("industry", value_type="string", allow_blank=False),
        FieldSpec("is_public", value_type="boolean", allow_blank=False),
        FieldSpec("stock_ticker", value_type="string_or_null", nullable=True),
    ),
)

CONVERSION_RATES = SourceSchema(
    name="conversion_rates",
    source_format="json",
    key_field="rate_pair",
    fields=(
        FieldSpec("dividend", value_type="number", allow_blank=False),
        FieldSpec("divisor", value_type="number", allow_blank=False),
    ),
)

SOURCE_SCHEMAS: dict[str, SourceSchema] = {
    ARTICLES.name: ARTICLES,
    COMPANIES.name: COMPANIES,
    CONVERSION_RATES.name: CONVERSION_RATES,
}


def get_source_schema(name: str) -> SourceSchema:
    """Return the structural contract for a known source dataset."""
    try:
        return SOURCE_SCHEMAS[name]
    except KeyError as exc:
        known = ", ".join(sorted(SOURCE_SCHEMAS))
        raise ValueError(f"Unknown dataset '{name}'. Known datasets: {known}.") from exc
