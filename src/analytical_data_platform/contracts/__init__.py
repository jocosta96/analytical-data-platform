"""Job contracts shared by pipeline engines."""

from analytical_data_platform.contracts.ingest import (
    BronzeIngest,
    IngestRequest,
    IngestStats,
)
from analytical_data_platform.contracts.silver import (
    ArticleSilverRequest,
    ArticleSilverStats,
    ArticleSilverTransform,
    CompanySilverRequest,
    CompanySilverStats,
    CompanySilverTransform,
)

__all__ = [
    "ArticleSilverRequest",
    "ArticleSilverStats",
    "ArticleSilverTransform",
    "BronzeIngest",
    "CompanySilverRequest",
    "CompanySilverStats",
    "CompanySilverTransform",
    "IngestRequest",
    "IngestStats",
]
