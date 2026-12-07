"""One OpenLineage run event reaches a local file transport."""

import json
from pathlib import Path
from uuid import uuid4

from openlineage.client.transport.file import FileConfig, FileTransport
from yipitdata_pipeline import yipitdata_pipeline

from analytical_data_platform.lineage.events import emit_task_lineage


def test_declared_assets_reach_a_local_transport(tmp_path: Path) -> None:
    dag = yipitdata_pipeline()
    task = dag.get_task("gold.load_dim_article")
    run_id = str(uuid4())
    log_path = tmp_path / "lineage.json"
    transport = FileTransport(FileConfig(log_file_path=str(log_path), append=True))

    emit_task_lineage(
        task_id=task.task_id,
        run_id=run_id,
        inlets=list(task.inlets),
        outlets=list(task.outlets),
        transport=transport,
    )

    event = json.loads(log_path.read_text(encoding="utf-8"))
    assert event["run"]["runId"] == run_id
    input_names = {item["name"] for item in event["inputs"]}
    output_names = {item["name"] for item in event["outputs"]}
    assert input_names == {"silver.articles", "gold.dim_company"}
    assert output_names == {"gold.dim_article", "dlq.dead_letters"}
