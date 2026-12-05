# Architecture & System Design Document
**Project:** Local Company ARR & Tech News Semantic Pipeline  
**Status:** POC
**Target Stack:** Python, Apache Airflow, Apache Spark (PySpark), Delta Lake, OpenLineage (Marquez), Sentence Transformers  

---

## 1. Executive Summary & Guiding Principle
The primary goal of this pipeline is to transform raw, semi-structured technology news articles and company records (~750 records) into two reliable, queryable data products:
1. **Historical Company ARR Warehouse:** A longitudinal dataset tracking normalized Annual Recurring Revenue (ARR) observations.
2. **Semantic Search Index:** Dense vector embeddings enabling similarity search across enriched AI/ML articles.

**Guiding Principle:** *Requirements drive technology choices.* While the current dataset fits easily in memory on a single node, this architecture implements a **Medallion Architecture** backed by transactional storage and workflow orchestration to guarantee idempotency, schema evolution, automated backfills, and end-to-end lineage out of the box.

---

## 2. Architecture Decision Record (ADR)

### Context
We evaluated three architectural patterns against the assignment's functional and non-functional requirements:
* **Alternative A (Python + DuckDB):** Lowest operational overhead and ideal for ~750 rows, but requires custom code for ACID upserts, schema migrations, and backfill orchestration.
* **Alternative B (Airflow + Python + DuckDB + OpenLineage):** Adds orchestration and dataset lineage, but retains a single-node analytical engine that limits the scalability narrative.
* **Alternative C (Airflow + Spark + Delta Lake + OpenLineage) — [SELECTED]:** Separates orchestration from compute and storage.

### Justification for Current Scale (~750 Records)
Introducing Spark and Airflow for <1,000 records carries higher setup complexity. However, **Alternative C is justified** because:
* **Zero-Rewrite Scalability:** Moving from 750 articles to 75 million articles requires changing cluster sizing, not application logic.
* **Native Reliability Primitives:** Delta Lake provides ACID `MERGE` operations (idempotency), Time Travel (auditing), and schema enforcement without custom boilerplate.
* **First-Class Observability:** Airflow + OpenLineage automatically captures job-level and dataset-level lineage alongside record-level foreign keys.

---

## 3. High-Level System Architecture

```text
                       [ Apache Airflow ]
               (Scheduling, Retries, Backfills)
                               │
                               ▼
                    [ PySpark Applications ]
                               │
        ┌──────────────────────┼──────────────────────┐
        ▼                      ▼                      ▼
 [ Bronze Layer ]       [ Silver Layer ]       [ Gold Layer ]
  (Delta Lake)           (Delta Lake)           (Delta Lake)
  Raw Ingestion    ──►  Cleaned, Parsed,  ──►  Star Schema &
  & Audit Logs          & Resolved Data        Semantic Index
                                                      │
                                      ┌───────────────┴───────────────┐
                                      ▼                               ▼
                            [ CSV Data Exports ]           [ OpenLineage / Marquez ]
                        - fact_arr_observation.csv          End-to-End Lineage Graph
                        - dim_company.csv
                        - dim_article.csv
                        - ai_articles_enriched.csv
```

---

## 4. Data Flow & Medallion Layers

### 4.1 Bronze Layer (Raw Ingestion)
* **Source:** Raw CSV/JSON article and company files.
* **Action:** Ingest raw payloads as-is into Delta tables (`bronze_articles`, `bronze_companies`) with ingestion metadata (`_ingested_at`, `_source_file`, `_batch_id`).
* **Data Quality:** No records dropped; preserves raw state for full historical replay.

### 4.2 Silver Layer (Cleansing, Normalization & Resolution)
* **Revenue Parsing:** Standardizes currencies to USD, computes arithmetic midpoints for revenue ranges (e.g., `$10M–$20M` $\rightarrow$ `$15,000,000`), and flags malformed strings.
* **Date Normalization:** Parses heterogeneous timestamps into ISO-8601 dates and derives `year`, `quarter`, and `month`.
* **Entity Resolution:** Matches company aliases and ambiguous mentions against canonical company profiles using deterministic rules and fuzzy matching, enriching records with company age and size tiers.
* **Quality Quarantine:** Records missing valid ARR values are quarantined from ARR fact generation while remaining available for article-level dimensions.

### 4.3 Gold Layer (Dimensional Modeling & Embeddings)
* **Star Schema Tables:**
  * `dim_company`: Canonical company attributes (industry, founding year, size, canonical name).
  * `dim_article`: Cleaned article metadata, publication dates, and source URLs.
  * `fact_arr_observation`: Validated ARR observations linked to `company_id`, `article_id`, and `observation_date`.
* **Semantic Search Index (`article_embeddings`):** Generates dense vector embeddings using `sentence-transformers` over article titles and summaries, stored alongside metadata for cosine similarity queries.

---

## 5. Business Logic & Export Specifications

All Gold tables are exported to deterministic CSV files. Specifically, **`ai_articles_enriched.csv`** enforces strict filtering logic:
* **Domain Filter:** `category == 'AI_ML'` **OR** `industry == 'AI_ML'`
* **Temporal Window:** `2022-01-01 <= publication_date < 2025-01-01`
* **Revenue Threshold:** `arr_usd > 50,000,000` (Strictly greater than $50M)
* **Completeness Check:** Validates presence of all required article, ARR, company metadata, derived age/size, and embedding columns prior to export.

---

## 6. CI/CD & Quality Assurance Pipeline

To ensure code reliability, maintainability, and reproducible deployments, the repository implements an automated **CI/CD pipeline using GitHub Actions, Codacy, and Docker Hub**.

```text
[ Pull Request / Push ]
          |
          +-----------------------+-----------------------+

          |                       |                       |
          v                       v                       v
  [ Linting & Tests ]    [ Codacy Analysis ]     [ Docker Build Test ]
 (Ruff, Pytest, Spark)   (Static Code Review)    (Verify Image Builds)

          |                       |                       |
          +-----------------------+-----------------------+
                                  |
                         (Merge to `main`)
                                  |
                                  v
                     [ Publish to Docker Hub ]
                  (Tags: `latest` & `<git-sha>`)
```

### Workflow Stages
1. **Continuous Integration (On Pull Request & Push):**
   * **Unit & Integration Testing (`pytest`):** Validates revenue parsing, date normalization, entity-resolution edge cases, and the strict filtering rules for `ai_articles_enriched.csv` using a local Spark test session.
   * **Static Code Analysis (Codacy):** Automatically scans Python modules and Airflow DAGs for code quality issues, security vulnerabilities, complexity smells, and test coverage regressions before merge.
   * **Build Verification:** Ensures the `Dockerfile` compiles cleanly without pushing artifacts on unmerged branches.
2. **Continuous Deployment (On Merge to `main`):**
   * **Container Registry Publishing:** Builds the production-ready pipeline image (packaging PySpark, Delta Lake JARs, and Sentence Transformers dependencies) and pushes it to **Docker Hub** tagged with both `latest` and the immutable commit SHA (`${{ github.sha }}`) for reproducible rollbacks.


---

## 7. Non-Functional Requirements & Operations

| **Evaluation Criterion** | **Architectural Implementation** |
| :--- | :--- |
| **Idempotency** | Deterministic surrogate keys (SHA-256 hashes of canonical identifiers + dates) paired with Delta Lake `MERGE INTO` statements ensure reruns produce zero duplicates. |
| **Backfills** | Airflow DAGs parameterized by `{{ ds }}` / execution intervals allow targeted partition reprocessing without impacting unrelated dates. |
| **Schema Evolution** | Additive changes are handled via Delta Lake `mergeSchema` options; breaking changes are managed through versioned Silver-to-Gold transformation scripts. |
| **Data Lineage** | **Macro-lineage:** OpenLineage emitter sends Spark/Airflow run events to Marquez.<br>**Micro-lineage:** Every row in `fact_arr_observation` retains `source_article_id` and `_batch_id` pointing back to Bronze. |
| **Future Scalability** | Decoupled storage (Delta/Parquet) and compute (Spark) allow seamless migration from local Docker containers to managed cloud environments (e.g., Databricks, EMR, GCP Dataproc). |
