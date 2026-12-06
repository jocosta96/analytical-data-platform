"""Pandas engine that writes bronze Parquet and returns ingestion stats."""

import csv
import hashlib
import io
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from analytical_data_platform.contracts.ingest import (
    BronzeIngest,
    IngestRequest,
    IngestStats,
)
from analytical_data_platform.errors import SourceStructureError
from analytical_data_platform.schemas.source_files import (
    FieldSpec,
    SourceSchema,
    get_source_schema,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SourceLineage:
    """Source-file facts and the Airflow run that ingested them."""

    source_file: str
    source_path: str
    source_checksum: str
    source_modified_at: datetime
    ingested_at: datetime
    execution_date: date
    pipeline_id: str
    batch_id: str


METADATA_COLUMNS = (
    "source_file",
    "source_path",
    "source_checksum",
    "source_modified_at",
    "ingested_at",
    "execution_date",
    "pipeline_id",
    "batch_id",
)
REJECT_COLUMNS = (
    "record_index",
    "reason",
    "raw_record",
    "source_file",
    "source_path",
    "source_modified_at",
    "execution_date",
    "pipeline_id",
    "batch_id",
)


class PandasBronzeIngest(BronzeIngest):
    """Ingest local CSV and JSON files with Pandas and write bronze Parquet."""

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))

    def ingest(self, request: IngestRequest) -> IngestStats:
        schema, path = _open_source(request)
        raw = path.read_bytes()
        checksum = hashlib.sha256(raw).hexdigest()
        columns, records, rejected = _read_records(path, raw, schema)
        lineage = _source_lineage(request, path, checksum, self._clock())
        frame = _with_lineage(
            pd.DataFrame.from_records(records, columns=list(columns)),
            lineage,
        )
        _write_frame(frame, request.bronze_path, _bronze_schema(schema, columns))
        rejects_path = _write_rejects(request, path, lineage, rejected)
        return _ingest_stats(request, schema, lineage, rejects_path, records, rejected)


def _open_source(request: IngestRequest) -> tuple[SourceSchema, Path]:
    schema = get_source_schema(request.dataset_name)
    path = Path(request.source)
    if not path.is_file():
        raise SourceStructureError(str(path), "Source file does not exist.")
    if path.suffix.lower() != f".{schema.source_format}":
        expected = schema.source_format
        raise SourceStructureError(
            str(path),
            f"Expected a .{expected} file for dataset '{schema.name}'.",
        )
    return schema, path


def _read_records(
    path: Path,
    raw: bytes,
    schema: SourceSchema,
) -> tuple[tuple[str, ...], list[dict[str, object]], list[dict[str, object]]]:
    text = _decode_utf8(path, raw)
    if schema.source_format == "csv":
        return _read_articles(path, text, schema)
    return _read_companies(path, text, schema)


def _source_lineage(
    request: IngestRequest,
    path: Path,
    checksum: str,
    ingested_at: datetime,
) -> SourceLineage:
    return SourceLineage(
        source_file=path.name,
        source_path=str(path.resolve()),
        source_checksum=checksum,
        source_modified_at=datetime.fromtimestamp(path.stat().st_mtime, tz=UTC),
        ingested_at=ingested_at,
        execution_date=request.execution_date,
        pipeline_id=request.pipeline_id,
        batch_id=request.batch_id,
    )


def _write_rejects(
    request: IngestRequest,
    path: Path,
    lineage: SourceLineage,
    rejected: list[dict[str, object]],
) -> Path | None:
    if not rejected:
        if request.rejects_path.exists():
            request.rejects_path.unlink()
        return None
    for item in rejected:
        item["batch_id"] = request.batch_id
        item["pipeline_id"] = request.pipeline_id
        item["execution_date"] = request.execution_date
        item["source_file"] = path.name
        item["source_path"] = lineage.source_path
        item["source_modified_at"] = lineage.source_modified_at
    reject_frame = pd.DataFrame.from_records(rejected, columns=list(REJECT_COLUMNS))
    _write_frame(reject_frame, request.rejects_path, _reject_schema())
    return Path(request.rejects_path)


def _ingest_stats(
    request: IngestRequest,
    schema: SourceSchema,
    lineage: SourceLineage,
    rejects_path: Path | None,
    records: list[dict[str, object]],
    rejected: list[dict[str, object]],
) -> IngestStats:
    stats = IngestStats(
        dataset_name=schema.name,
        batch_id=request.batch_id,
        pipeline_id=request.pipeline_id,
        execution_date=request.execution_date,
        source_path=lineage.source_path,
        source_checksum=lineage.source_checksum,
        source_modified_at=lineage.source_modified_at,
        ingested_at=lineage.ingested_at,
        bronze_path=Path(request.bronze_path),
        rejects_path=rejects_path,
        record_count=len(records),
        reject_count=len(rejected),
    )
    logger.info(
        "bronze ingest completed",
        extra={
            "dataset_name": stats.dataset_name,
            "batch_id": stats.batch_id,
            "record_count": stats.record_count,
            "reject_count": stats.reject_count,
            "source_checksum": stats.source_checksum,
        },
    )
    return stats


def _decode_utf8(path: Path, raw: bytes) -> str:
    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise SourceStructureError(
            str(path), "Source file is not valid UTF-8."
        ) from exc


def _read_articles(
    path: Path,
    text: str,
    schema: SourceSchema,
) -> tuple[tuple[str, ...], list[dict[str, object]], list[dict[str, object]]]:
    if text.strip() == "":
        raise SourceStructureError(str(path), "Source file is empty.")

    reader = csv.DictReader(io.StringIO(text, newline=""))
    fieldnames = _csv_fieldnames(path, reader.fieldnames)
    missing = [name for name in schema.required_columns if name not in fieldnames]
    if missing:
        joined = ", ".join(missing)
        raise SourceStructureError(
            str(path), f"CSV is missing required columns: {joined}."
        )

    records: list[dict[str, object]] = []
    rejected: list[dict[str, object]] = []
    for index, row in enumerate(reader, start=2):
        if None in row or any(
            row.get(column) is None for column in schema.required_columns
        ):
            rejected.append(
                _reject(index, "Row does not match the CSV header.", _csv_raw(row))
            )
            continue
        reason = _blank_reason(row, schema.fields)
        if reason is not None:
            rejected.append(
                _reject(index, reason, {column: row[column] for column in fieldnames})
            )
            continue
        records.append({column: row[column] for column in fieldnames})
    return fieldnames, records, rejected


def _read_companies(
    path: Path,
    text: str,
    schema: SourceSchema,
) -> tuple[tuple[str, ...], list[dict[str, object]], list[dict[str, object]]]:
    if text.strip() == "":
        raise SourceStructureError(str(path), "Source file is empty.")
    if schema.key_field is None:
        raise SourceStructureError(
            str(path), "JSON dataset schema is missing a key field."
        )

    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise SourceStructureError(
            str(path),
            f"JSON is malformed: {exc.msg} at line {exc.lineno}.",
        ) from exc
    if not isinstance(payload, dict):
        raise SourceStructureError(
            str(path), "JSON source must be an object keyed by name."
        )

    columns = list(schema.required_columns)
    records: list[dict[str, object]] = []
    rejected: list[dict[str, object]] = []
    for index, (key, value) in enumerate(payload.items(), start=1):
        record, reason = _company_record(schema, key, value)
        if reason is not None or record is None:
            rejected.append(
                _reject(
                    index,
                    reason or "Record is malformed.",
                    _json_raw(schema.key_field, key, value),
                )
            )
            continue
        for column in record:
            if column not in columns:
                columns.append(column)
        records.append(record)
    return tuple(columns), records, rejected


def _csv_fieldnames(path: Path, fieldnames: list[str] | None) -> tuple[str, ...]:
    if not fieldnames:
        raise SourceStructureError(str(path), "CSV header is missing.")
    if any(name is None or str(name).strip() == "" for name in fieldnames):
        raise SourceStructureError(
            str(path), "CSV header contains an empty column name."
        )
    names = tuple(str(name) for name in fieldnames)
    if len(names) != len(set(names)):
        raise SourceStructureError(
            str(path), "CSV header contains duplicate column names."
        )
    return names


def _blank_reason(
    row: dict[str, str | None], fields: tuple[FieldSpec, ...]
) -> str | None:
    for field in fields:
        if field.allow_blank:
            continue
        value = row.get(field.name)
        if value is None or value.strip() == "":
            return f"Required field '{field.name}' is missing."
    return None


def _company_record(
    schema: SourceSchema,
    key: str,
    value: object,
) -> tuple[dict[str, object] | None, str | None]:
    key_field = schema.key_field or "company_name"
    if key.strip() == "":
        return None, f"Required field '{key_field}' is missing."
    if not isinstance(value, dict):
        return None, "Record must be a JSON object."

    missing = [field.name for field in schema.fields if field.name not in value]
    if missing:
        return None, f"Record is missing required fields: {', '.join(missing)}."

    record: dict[str, object] = {key_field: key}
    for field in schema.fields:
        reason = _field_reason(field, value[field.name])
        if reason is not None:
            return None, reason
        record[field.name] = value[field.name]
    for extra_key, extra_value in value.items():
        if extra_key not in record:
            record[str(extra_key)] = _parquet_extra(extra_value)
    return record, None


def _field_reason(field: FieldSpec, value: object) -> str | None:
    if value is None:
        if field.nullable:
            return None
        return f"Required field '{field.name}' is missing."
    if not _matches_type(value, field.value_type):
        return f"Field '{field.name}' has an unsupported type."
    if isinstance(value, str) and not field.allow_blank and value.strip() == "":
        return f"Required field '{field.name}' is missing."
    return None


def _matches_type(value: object, value_type: str | None) -> bool:
    if value_type == "string":
        return isinstance(value, str)
    if value_type == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if value_type == "boolean":
        return isinstance(value, bool)
    if value_type == "string_or_null":
        return value is None or isinstance(value, str)
    if value_type == "number":
        return isinstance(value, int | float) and not isinstance(value, bool)
    return True


def _parquet_extra(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value)


def _csv_raw(row: dict[str | None, str | list[str] | None]) -> dict[str, object]:
    raw: dict[str, object] = {}
    for key, value in row.items():
        column = "<extra>" if key is None else str(key)
        raw[column] = value
    return raw


def _json_raw(key_field: str, key: str, value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return {
            key_field: key,
            **{str(item_key): item_value for item_key, item_value in value.items()},
        }
    return {key_field: key, "value": value}


def _reject(
    index: int, reason: str, raw_record: dict[str, object]
) -> dict[str, object]:
    return {
        "record_index": index,
        "reason": reason,
        "raw_record": json.dumps(raw_record, default=str),
    }


def _with_lineage(frame: pd.DataFrame, lineage: SourceLineage) -> pd.DataFrame:
    frame["source_file"] = lineage.source_file
    frame["source_path"] = lineage.source_path
    frame["source_checksum"] = lineage.source_checksum
    frame["source_modified_at"] = lineage.source_modified_at
    frame["ingested_at"] = lineage.ingested_at
    frame["execution_date"] = lineage.execution_date
    frame["pipeline_id"] = lineage.pipeline_id
    frame["batch_id"] = lineage.batch_id
    return frame


def _bronze_schema(schema: SourceSchema, columns: tuple[str, ...]) -> pa.Schema:
    fields = [_arrow_field(schema, column) for column in columns]
    fields.extend(
        [
            pa.field("source_file", pa.string()),
            pa.field("source_path", pa.string()),
            pa.field("source_checksum", pa.string()),
            pa.field("source_modified_at", pa.timestamp("us", tz="UTC")),
            pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
            pa.field("execution_date", pa.date32()),
            pa.field("pipeline_id", pa.string()),
            pa.field("batch_id", pa.string()),
        ]
    )
    return pa.schema(fields)


def _arrow_field(schema: SourceSchema, column: str) -> pa.Field:
    spec = next((field for field in schema.fields if field.name == column), None)
    if (
        column == schema.key_field
        or spec is None
        or spec.value_type in {None, "string"}
    ):
        return pa.field(column, pa.string())
    if spec.value_type == "integer":
        return pa.field(column, pa.int64())
    if spec.value_type == "boolean":
        return pa.field(column, pa.bool_())
    if spec.value_type == "number":
        return pa.field(column, pa.float64())
    return pa.field(column, pa.string(), nullable=True)


def _reject_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("record_index", pa.int64()),
            pa.field("reason", pa.string()),
            pa.field("raw_record", pa.string()),
            pa.field("source_file", pa.string()),
            pa.field("source_path", pa.string()),
            pa.field("source_modified_at", pa.timestamp("us", tz="UTC")),
            pa.field("execution_date", pa.date32()),
            pa.field("pipeline_id", pa.string()),
            pa.field("batch_id", pa.string()),
        ]
    )


def _write_frame(frame: pd.DataFrame, path: Path, schema: pa.Schema) -> None:
    if frame.empty:
        table = pa.Table.from_pylist([], schema=schema)
    else:
        aligned = frame.reindex(columns=[field.name for field in schema])
        table = pa.Table.from_pandas(aligned, schema=schema, preserve_index=False)
    table = table.replace_schema_metadata(None)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    pq.write_table(table, temporary)
    temporary.replace(path)
