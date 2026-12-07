"""Replace one phase and dataset slice of the dead-letter table.

The file is ``data/dlq/dead_letters.duckdb``. It is not a medallion layer.
Each job deletes and inserts only its own slice in one transaction.
"""

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import duckdb
import pandas as pd

from analytical_data_platform.errors import GoldInputError

DEAD_LETTERS = "dead_letters"
PHASE_GOLD = "gold"
_COLUMNS = (
    "phase",
    "dataset",
    "reason_code",
    "entity_id",
    "batch_id",
    "pipeline_id",
    "execution_date",
    "recorded_at",
    "payload",
)


@dataclass(frozen=True)
class DeadLetter:
    """One dead-letter row before the writer stamps phase and dataset."""

    reason_code: str
    entity_id: str | None
    batch_id: str
    pipeline_id: str
    execution_date: date
    recorded_at: datetime
    payload: str


def replace_dead_letter_slice(
    database: Path,
    *,
    phase: str,
    dataset: str,
    records: Sequence[DeadLetter],
) -> tuple[int, str]:
    """Replace one slice. Return the row count and the slice checksum."""
    if phase.strip() == "" or dataset.strip() == "":
        raise ValueError("phase and dataset are required.")
    frame = _frame(phase, dataset, records)
    checksum = _checksum(frame)
    _prepare(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("BEGIN TRANSACTION")
        _ensure_table(connection, database)
        connection.execute(
            "DELETE FROM dead_letters WHERE phase = ? AND dataset = ?",
            [phase, dataset],
        )
        if not frame.empty:
            connection.register("incoming", frame)
            connection.execute(
                "INSERT INTO dead_letters "
                "SELECT phase, dataset, reason_code, entity_id, batch_id, "
                "pipeline_id, execution_date, recorded_at, payload "
                "FROM incoming"
            )
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()
    return len(frame), checksum


def _frame(phase: str, dataset: str, records: Sequence[DeadLetter]) -> pd.DataFrame:
    columns = list(_COLUMNS)
    if not records:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame(
        {
            "phase": phase,
            "dataset": dataset,
            "reason_code": [record.reason_code for record in records],
            "entity_id": pd.Series(
                [record.entity_id for record in records], dtype="string"
            ),
            "batch_id": [record.batch_id for record in records],
            "pipeline_id": [record.pipeline_id for record in records],
            "execution_date": [record.execution_date for record in records],
            "recorded_at": [record.recorded_at for record in records],
            "payload": [record.payload for record in records],
        }
    )


def _checksum(frame: pd.DataFrame) -> str:
    if frame.empty:
        return hashlib.sha256(b"").hexdigest()
    ordered = frame.sort_values(
        ["entity_id", "reason_code", "payload"],
        kind="mergesort",
        na_position="last",
    )
    payload = ordered.to_csv(index=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _prepare(database: Path) -> None:
    if database.exists() and not database.is_file():
        raise GoldInputError(str(database), "Dead-letter path must be a file.")
    database.parent.mkdir(parents=True, exist_ok=True)


def _ensure_table(connection: duckdb.DuckDBPyConnection, database: Path) -> None:
    existing = [
        row[0]
        for row in connection.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = ? ORDER BY ordinal_position",
            [DEAD_LETTERS],
        ).fetchall()
    ]
    if existing and existing != list(_COLUMNS):
        raise GoldInputError(
            str(database),
            "dead_letters column list does not match the expected schema.",
        )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS dead_letters ("
        "phase VARCHAR, "
        "dataset VARCHAR, "
        "reason_code VARCHAR, "
        "entity_id VARCHAR, "
        "batch_id VARCHAR, "
        "pipeline_id VARCHAR, "
        "execution_date DATE, "
        "recorded_at TIMESTAMPTZ, "
        "payload VARCHAR)"
    )
