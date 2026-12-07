"""Build one OpenLineage run event from a task's declared assets.

Airflow emits this event when Compose sets ``AIRFLOW__OPENLINEAGE__TRANSPORT``.
A test can pass a local transport and confirm the dataset names and run id.
"""

from collections.abc import Sequence
from datetime import UTC, datetime

from airflow.sdk import Asset
from openlineage.client import OpenLineageClient
from openlineage.client.run import Dataset, Job, Run, RunEvent, RunState
from openlineage.client.transport.transport import Transport

_NAMESPACE = "yipitdata"
_PRODUCER = "https://github.com/jocosta96/analytical-data-platform"


def emit_task_lineage(
    *,
    task_id: str,
    run_id: str,
    inlets: Sequence[Asset],
    outlets: Sequence[Asset],
    transport: Transport,
    event_time: datetime | None = None,
) -> None:
    """Send one COMPLETE run event built from inlet and outlet assets."""
    event = _run_event(
        task_id=task_id,
        run_id=run_id,
        inlets=inlets,
        outlets=outlets,
        event_time=event_time or datetime.now(UTC),
    )
    OpenLineageClient(transport=transport).emit(event)


def _run_event(
    *,
    task_id: str,
    run_id: str,
    inlets: Sequence[Asset],
    outlets: Sequence[Asset],
    event_time: datetime,
) -> RunEvent:
    moment = event_time
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return RunEvent(
        eventType=RunState.COMPLETE,
        eventTime=moment.isoformat(),
        run=Run(runId=run_id),
        job=Job(namespace=_NAMESPACE, name=task_id),
        producer=_PRODUCER,
        inputs=[_dataset(asset) for asset in inlets],
        outputs=[_dataset(asset) for asset in outlets],
    )


def _dataset(asset: Asset) -> Dataset:
    return Dataset(namespace=_NAMESPACE, name=asset.name)
