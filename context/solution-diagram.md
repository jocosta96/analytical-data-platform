# Solution diagram

Interview view of the YipitData pipeline: seven parts that meet only on a contract, then the medallion write order.

## Seven separate parts

Orchestration orders work. Jobs are the contract. Compute runs one engine. Rules are ordinary functions. Storage holds files. Observability records the run. CI/CD checks the code and publishes the image. None of them contains the others.

```mermaid
flowchart LR
  orch["Orchestration<br/>dags/yipitdata_pipeline.py<br/>Airflow orders tasks<br/>date and run id in<br/>no business rules"]
  jobs["Jobs<br/>jobs/<br/>one dataset per call<br/>paths, counts, checksums out<br/>no rows, no frames"]
  compute["Compute<br/>engines/<br/>Pandas implements the job<br/>a later engine is the same job<br/>frames stay inside"]
  rules["Rules<br/>rules/<br/>one value at a time<br/>ARR, dates, company match<br/>no files, no frames"]
  storage["Storage<br/>data/<br/>Parquet, DuckDB, CSV<br/>landing through gold<br/>no schedule, no rules"]
  obs["Observability<br/>lineage/<br/>logs, stats, OpenLineage<br/>Marquez when transport is set<br/>lineage is not the warehouse"]
  cicd["CI/CD<br/>.github/workflows/ci-cd.yml<br/>Ruff, Pytest, Codacy<br/>image build on PR and main<br/>Docker Hub push on main only"]

  orch -->|"one task"| jobs
  jobs -->|"one engine"| compute
  compute -->|"calls functions"| rules
  compute -->|"writes files"| storage
  jobs -->|"logs and asset events"| obs
  jobs -.->|"stats only"| orch
  cicd -.->|"checks the code"| jobs
```

A schedule change, a job change, a new engine, a rule change, a file-layout change, a lineage-backend change, and a CI change do not have to land together. Replacing Pandas means a new engine for the same job, the same functions in `rules/`, and the same stats. CI does not write the warehouse.

## What the requirements ask the architecture to solve

The functional and technical guides describe unreliable source text, company names that do not match the catalog, ARR that must stay a history, search by meaning and by attributes, and a run that can be repeated. This is the answer. It is not a map of each requirement.

| Problem | What the architecture does |
|---|---|
| Source values are not analytical | Landing files stay immutable. Bronze keeps the text. `rules/` parses revenue, dates, and categories. Invalid money is null. The article row stays. Only a valid ARR becomes a fact. |
| The article name is not the catalog name | Silver articles and silver companies do not join. Gold records the match method and score. An ambiguous or unmatched name stays unresolved. |
| ARR over time is a history | One fact row per article, dated by publication. A rerun merges that id and keeps observations the current file omitted. The latest and quarterly views use the latest observation date. |
| Find articles by words and by attributes | Every article gets a `FLOAT[384]` vector. `top_similar_articles` stores ranks 1–3. `find_similar_articles` is a read: structured filters, then cosine similarity. |
| The same day must be safe to run again | Bronze is one partition per date. Dimensions are replaced from current silver. Jobs return paths, counts, and checksums. A later engine implements the same job and calls the same functions. |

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

The seven parts stay separate through the medallion. Airflow still only orders tasks. Each task still calls one job. The engine still calls `rules/` and still writes one dataset's files.

## Warehouse entities

Gold in `warehouse.duckdb` is a star around `fact_arr_observation`. The lines are joins, not declared foreign keys. `company_id` may be null. Silver companies and silver articles stay apart until the gold article load. `latest_company_arr` and `quarterly_company_arr` are views. `ai_articles_enriched.csv` is an export, not a table.

```mermaid
erDiagram
  dim_company ||--o{ dim_article : "company_id"
  dim_company ||--o{ fact_arr_observation : "company_id"
  dim_date ||--o{ dim_article : "published_date"
  dim_date ||--o{ fact_arr_observation : "observation_date"
  dim_article ||--o| fact_arr_observation : "article_id"
  dim_article ||--o{ article_embeddings : "article_id"
  dim_article ||--o{ top_similar_articles : "source_article_id"
  dim_article ||--o{ top_similar_articles : "recommended_article_id"

  dim_company {
    string company_id PK
    string company_name
    string industry
    int employee_count
  }
  dim_date {
    date date_day PK
    int year
    int quarter
    int month
  }
  dim_article {
    string article_id PK
    string company_id FK
    date published_date FK
    int arr_usd
    string company_match_status
  }
  fact_arr_observation {
    string observation_id PK
    string article_id FK
    string company_id FK
    date observation_date FK
    int arr_usd
  }
  article_embeddings {
    string article_id PK
    string model_version PK
    float embedding
  }
  top_similar_articles {
    string source_article_id PK
    int rank PK
    string recommended_article_id FK
    float similarity_score
  }
```

`observation_id` is the SHA-256 of `article_id`, so one article has at most one observation, and only a valid ARR is inserted. Each source article keeps ranks 1–3 in `top_similar_articles` and excludes itself. The second line to that table is the recommended article.

## Where to read more

- [Architecture](./architecture.md)
- [DAG](../dags/yipitdata_pipeline.py)
- [Jobs](../src/analytical_data_platform/jobs/)
- [Engines](../src/analytical_data_platform/engines/)
- [Rules](../src/analytical_data_platform/rules/)
- [OpenLineage assets](../src/analytical_data_platform/lineage/lineage_config.py)
- [CI/CD workflow](../.github/workflows/ci-cd.yml)
- [Data files](../data/)
- [Interview walkthrough](../humans_only/presentation.md)
- [Runbook](../humans_only/runbook.md)
