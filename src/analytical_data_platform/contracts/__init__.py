"""Job contracts shared by pipeline engines."""

from analytical_data_platform.contracts.ingest import (
    BatchIngestResult,
    BronzeIngest,
    IngestRequest,
    IngestStats,
)

__all__ = [
    "BatchIngestResult",
    "BronzeIngest",
    "IngestRequest",
    "IngestStats",
]
