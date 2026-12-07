# Solution diagram

Interview view of the YipitData pipeline: four separate concerns, then the medallion write order.

## Concerns

Orchestration orders work. Compute runs it. Storage holds files. Observability records the run. Development quality stays off the runtime path.

```mermaid
flowchart LR
  orch["Orchestration<br/>Airflow DAG yipitdata_pipeline<br/>dags/yipitdata_pipeline.py<br/>schedules and orders tasks<br/>no business rules"]
  comp["Compute<br/>Python jobs and Pandas engines<br/>call ordinary functions in rules/<br/>return paths, counts, checksums"]
  stor["Storage<br/>local files under data/<br/>Parquet, DuckDB, CSV"]
  obs["Observability<br/>structured logs and job stats<br/>OpenLineage assets<br/>lineage is not the warehouse"]
  mq["Marquez<br/>receives events only when<br/>Docker Compose is up and<br/>AIRFLOW__OPENLINEAGE__TRANSPORT<br/>points at Marquez"]
  dev["Development quality<br/>Codacy, Ruff, Pytest<br/>not runtime data observability"]

  orch -->|"one task, one dataset job"| comp
  comp -->|"writes files"| stor
  comp -->|"logs, stats, asset events"| obs
  obs --> mq
  dev -.->|"checks the code before a run"| comp
```

## Medallion, one dataset per task

Bronze tasks can run together. Silver companies finish before silver articles because both write `silver.duckdb`. Gold writers share `warehouse.duckdb`, so they run one after another. The DLQ sits beside the layers.

```mermaid
flowchart TB
  subgraph rawBox["data/00_raw landing"]
    direction LR
    tn["tech_news.csv"]
    cm["company_metadata.json"]
    cr["conversion_rates.json<br/>dividend / divisor"]
  end

  subgraph bronzeBox["data/10_bronze Parquet, tasks may run together"]
    direction LR
    ba["articles"]
    bc["companies"]
    br["conversion_rates"]
  end

  subgraph silverBox["data/20_silver/silver.duckdb, companies then articles"]
    direction LR
    sc["companies"]
    sa["articles<br/>cleaned apart<br/>no company match"]
    sc -->|"finishes first, same DuckDB file"| sa
  end

  subgraph goldBox["data/30_gold/warehouse.duckdb, chained writers"]
    direction TB
    dc["dim_company"]
    dd["dim_date"]
    da["dim_article<br/>company match here<br/>silver articles joined to silver companies"]
    fact["fact_arr_observation"]
    emb["article_embeddings"]
    top["top_similar_articles<br/>gold write"]
    ai["ai_articles_enriched"]
    dc --> dd --> da --> fact --> emb --> top --> ai
  end

  views["views in warehouse.duckdb<br/>latest_company_arr<br/>quarterly_company_arr"]
  csv["data/30_gold/exports<br/>latest_arr.csv<br/>quarterly_arr.csv"]
  dlq["data/dlq<br/>dead_letters.duckdb<br/>beside the medallion"]
  search["find_similar_articles<br/>reads the warehouse<br/>not an Airflow task"]

  tn --> ba
  cm --> bc
  cr --> br
  bc --> sc
  ba --> sa
  br --> sa
  sa --> dc
  sc -.->|"joined only in the gold article load"| da
  fact -->|"same task"| views
  fact -->|"same task"| csv
  da -.-> dlq
  fact -.-> dlq
  emb -.-> dlq
  emb -.->|"read"| search
  da -.->|"read"| search
  dc -.->|"read"| search
```

Orchestration, compute, storage, and observability stay separate so a schedule change, a job change, a file layout change, and a lineage backend change do not have to land together. A later engine is a new job implementation: the same functions in `rules/`, and the same storage contracts for paths, counts, and checksums.

## Where to read more

- [Architecture](../context/architecture.md)
- [DAG](../dags/yipitdata_pipeline.py)
- [Jobs](../src/analytical_data_platform/jobs/)
- [Engines](../src/analytical_data_platform/engines/)
- [Rules](../src/analytical_data_platform/rules/)
- [OpenLineage assets](../src/analytical_data_platform/lineage/lineage_config.py)
- [Data files](../data/)
- [Interview walkthrough](./presentation.md)
- [Runbook](./runbook.md)
