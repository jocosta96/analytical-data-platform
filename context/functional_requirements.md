# Functional Requirements Guide
## YipitData Data Engineering Pipeline

**Version:** 1.1  
**Status:** Current  
**Purpose:** Business behavior, business rules, expected outputs, and acceptance criteria.

This guide owns functional behavior. Typed columns, file layout, and technology choices are in `context/techinical_requirements.md`. The model grain, lineage, and reliability past one local batch are in `context/architecture.md`. The picture of how the architecture answers these requirements is in `context/solution-diagram.md`. How to run the pipeline is in `README.md`.

---

## 1. Introduction

### 1.1 Purpose

This document defines the functional requirements for a data pipeline responsible for ingesting, processing, enriching, and analyzing technology-company news articles and their associated Annual Recurring Revenue (ARR) information.

The solution must transform raw source data into structured, queryable datasets while providing data quality controls, company enrichment, historical ARR analysis, and semantic article search.

### 1.2 Scope

The platform will process two primary input sources:

- `tech_news.csv`: Technology news articles containing company names, publication dates, categories, revenue information, and article content.
- `company_metadata.json`: Company reference information containing canonical names, aliases, industry, founding year, headquarters, employee count, and public-company information.

The pipeline will produce:

- Standardized and enriched article records.
- Company dimension records.
- Historical ARR observations.
- Article embeddings.
- Similarity relationships between articles.
- Analytical views.
- CSV exports for downstream consumption.

### 1.3 Business Objectives

The platform must:

1. Consolidate technology news and company metadata.
2. Standardize financial and temporal information.
3. Resolve inconsistent company names.
4. Identify AI-related companies and articles.
5. Build historical ARR observations.
6. Enable structured and semantic article discovery.
7. Maintain traceability between source records and generated datasets.
8. Support repeatable and reliable pipeline execution.

---

## 2. Functional Requirements

### FR-001 — Source Data Ingestion

The system must ingest the following files:

- `tech_news.csv`
- `company_metadata.json`

Requirements:

- Read the source files without modifying their original contents.
- Preserve the original source values for auditing and troubleshooting.
- Validate the expected file structure and required fields.
- Identify missing or malformed input records.
- Associate each execution with a unique batch identifier.
- Record source file metadata and processing timestamps.

**Expected behavior:**

A source file that does not meet the expected structural requirements must cause the ingestion process to fail with a descriptive validation error.

Individual records with invalid business data should be handled according to the applicable data quality rules rather than automatically terminating the entire pipeline.

### FR-002 — Revenue and ARR Normalization

The system must normalize revenue values into USD.

Supported representations include:

- `$5.2B`
- `$5,200,000,000`
- `5.2 billion`
- `500M USD`
- `€2.1B`
- `£1B`
- `¥150B`
- Revenue ranges such as `$10M-$20M`

Currency conversion rates come from the daily `conversion_rates.json` file. Bronze stores one row per pair with `rate_pair`, `dividend`, and `divisor`. Article silver converts to USD using `dividend / divisor` (for example `EUR_USD` with dividend `1.10` and divisor `1.00`, and `JPY_USD` with dividend `1.00` and divisor `150.00`).

Business rules:

1. Convert all valid revenue values to USD.
2. Convert ranges using their midpoint.
3. Store normalized values as integers.
4. Preserve the original revenue representation.
5. Missing or undisclosed revenue must be represented as NULL.
6. Invalid or unsupported revenue values must not be interpreted as zero.
7. Records with invalid or missing ARR must remain available in the article dataset.
8. Only records with valid ARR values may generate ARR fact records.

Revenue parsing statuses:

| Status | Description |
|---|---|
| VALID | Revenue successfully parsed and converted. |
| MISSING | Revenue is null or empty. |
| UNDISCLOSED | Revenue explicitly marked as unavailable. |
| INVALID_FORMAT | Revenue cannot be interpreted. |
| UNSUPPORTED_CURRENCY | Currency is not supported. |

**Acceptance criteria:**

- `$5.2B` produces `5200000000`.
- `€2.1B` produces `2310000000`.
- `£1B` produces `1270000000`.
- `¥150B` produces `1000000000`.
- `$10M-$20M` produces `15000000`.
- Missing values do not produce ARR observations.

### FR-003 — Publication Date Normalization

The system must standardize publication dates into a consistent date representation.

Supported input formats include:

- ISO: `2024-03-15`
- US: `03/15/2024`
- European: `15/03/2024`

Business rules:

1. Normalize valid dates to a date.
2. Preserve the original date value.
3. Identify invalid or missing dates.
4. Leave year, quarter, and month to `dim_date`.

Date policy:

- Try `YYYY-MM-DD` first.
- Parse remaining non-blank values with day first (`DD/MM/YYYY`), so `06/12/2026` is 6 December 2026 and `04/05/2024` is 4 May 2024.
- A slash date that cannot be a day-first date may still resolve when only the other reading is a real date, so `03/15/2024` is 15 March 2024.
- Blank values are `MISSING`. A non-blank value that does not parse, such as `2024-02-31`, is `INVALID`.

### FR-004 — Category Normalization

The system must normalize article categories into a standardized taxonomy.

Examples:

| Original Category | Normalized Category |
|---|---|
| AI | AI_ML |
| Artificial Intelligence | AI_ML |
| Machine Learning | AI_ML |
| Artificial Intelligence / Machine Learning | AI_ML |
| Fintech | FINTECH |
| Cybersecurity | CYBERSECURITY |

Requirements:

- Normalize equivalent category names.
- Preserve the original category.
- Support configurable mappings.
- Identify categories that do not match the taxonomy.

### FR-005 — Company Identification and Resolution

Gold matches each silver article company name to a silver company. Silver does not perform that match. Silver articles keep the company name from the article file. Silver companies store the canonical name, aliases, and `company_size_category`.

The system must associate articles with canonical companies from the metadata source.

Both the article name and the catalog name pass through one comparison key before the strategies below: Unicode NFKC, case-fold, `&` to `and`, punctuation turned into spaces, a leading `the` removed, trailing legal-form tokens removed while a token remains (`inc`, `incorporated`, `corp`, `corporation`, `llc`, `ltd`, `limited`, `plc`, `llp`, `lp`, `gmbh`, `ag`, `sa`, `nv`, `bv`, `co`, and `technologies`), then the remaining spaces deleted. `Data Robot` and `DataRobot` are an exact match. `company_id` stays the hash of the lighter identity key, case-fold plus collapsed whitespace.

A name that contains `/` is accepted only when every part resolves to the same company by exact name or alias. Fuzzy matching is not used on the parts. `The Boring Company / SpaceX` stays unresolved.

Matching strategies must be evaluated in the following order:

1. Exact company-name match on the comparison key.
2. Explicit alias match on the comparison key.
3. Fuzzy name matching on the comparison key.

Suggested fuzzy matching thresholds:

| Similarity Score | Result |
|---|---|
| >= 95 | Automatically accepted |
| 85–94 | Ambiguous; requires review |
| < 85 | Unmatched |

Thresholds must be configurable.

Requirements:

- Resolve article company names to a canonical company.
- Preserve the original article company name.
- Record the matching method and confidence score.
- Identify ambiguous and unmatched records.
- Generate reports for unresolved company names.
- Do not silently associate an ambiguous company with an arbitrary metadata record.

Aliases are not part of the vendor company file. They live in `data/reference/company_aliases.csv` with columns `company_name` and `alias`. `company_name` is the canonical metadata name. Silver companies reads that file and stores the alias list. A canonical name that is not in the company batch fails the silver companies job. A company with no rows keeps an empty alias list.

Review unresolved names before adding an alias:

1. Run the pipeline.
2. Open `data/dlq/exports/unresolved_company_names.csv`. Each row is an article whose company name did not receive a `company_id`.
3. Add a row to `company_aliases.csv` only when that article name is the same catalog company under another name, such as an acronym or a rebrand.
4. Leave the row unresolved when the name is a company that is not in company metadata, or when one string names two companies, such as `The Boring Company / SpaceX`.
5. Rerun silver companies and gold articles. A resolved name leaves the report. The original article company name stays on the article.

Unresolved names are written to `data/dlq/dead_letters.duckdb`, table `dead_letters`, with `phase = gold`, `dataset = dim_article`, and `reason_code` `AMBIGUOUS` or `UNMATCHED`. The JSON payload holds `article_id`, `original_company_name`, `method`, and `score`. The article still lands in `dim_article`. The readable report is `data/dlq/exports/unresolved_company_names.csv`, flattened from that payload. Each article load replaces only that phase and dataset slice.

### FR-006 — Company Enrichment

Gold applies this enrichment when it matches silver articles to silver companies. Silver articles do not receive company attributes.

For successfully matched companies, enrich article records with:

- Industry.
- Founding year.
- Headquarters.
- Employee count.
- Public/private status.
- Stock ticker.

Derived attributes:

**Company age**

`company_age = publication_year - founded_year`

If the founding year is unavailable or the article predates the founding year, company age must be NULL.

**Company size classification**

| Employee Count | Classification |
|---|---|
| < 10,000 | Small |
| 10,000–30,000 | Medium |
| > 30,000 | Large |

Missing employee counts must produce a NULL classification. `COMPANY_SIZE_BANDS` uses inclusive `min_employees` and `max_employees` on every row. Counts above the Large row’s upper sentinel are treated as data errors and also produce NULL.

Companies silver stores `company_size_category` on each company row using the same bands.

### FR-007 — AI-Related Article Identification

Silver marks an article from its category alone. The star schema also uses the matched company industry.

The system must identify AI-related records using both article category and company industry.

An article is considered AI-related when:

`category = AI_ML OR industry = AI_ML`

The implementation must not require both conditions to be true.

### FR-008 — Article Data Modeling

The system must maintain a structured article dataset containing:

- Article identifier.
- Article title.
- Original company name.
- Publication date.
- Normalized category.
- ARR in USD.
- Summary.
- URL.
- Company enrichment attributes.
- Derived company age.
- Company size classification.
- Source lineage information.

Articles with missing ARR must remain available in this dataset.

### FR-009 — ARR Historical Observations

The system must create historical ARR observations based on valid article revenue information.

Each observation must contain:

- Observation identifier.
- Company identifier.
- Article identifier.
- Observation date.
- ARR in USD.
- Original revenue value.
- Original currency.
- Currency conversion rate.
- Source batch information.

Business rules:

1. One valid article ARR value generates one observation.
2. Invalid or missing ARR values must not generate observations.
3. The observation date must be based on the article publication date.
4. ARR values must represent reported observations, not cumulative revenue.
5. Multiple observations for the same company must be preserved.
6. The default gold load merges `fact_arr_observation` on `observation_id`. The same id and the same ARR fields leave the row, including `created_at`. Changed ARR fields update the measurement columns and leave `created_at`. A new id is inserted. An id absent from the current silver snapshot is kept.
7. An explicit full refresh deletes the fact table and inserts the current frame. Dimensions stay a delete-and-insert snapshot.
8. An article that fails the valid-ARR rule is absent from the fact and is written to `dead_letters` with `phase = gold`, `dataset = fact_arr_observation`, and `reason_code` `MISSING_ARR` or `INVALID_ARR`. The payload holds the article id and the revenue parse status. A kept historical observation is not a dead-letter row.

### FR-010 — Latest ARR Reporting

The system must provide a view identifying the latest ARR observation for each company.

The latest observation must be selected using the observation date.

The system must not use the maximum ARR value as a substitute for the latest observation.

### FR-011 — Quarterly ARR Reporting

The system must provide a quarterly ARR view.

Business rules:

- Group observations by company and calendar quarter.
- Select the latest observation within each company-quarter.
- Preserve the corresponding observation date and article reference.
- Do not sum ARR observations.

### FR-012 — AI Articles Export

The system must generate:

`ai_articles_enriched.csv`

The export must contain the following columns:

`article_id, title, company_name, published_date, category, arr_usd, summary, url, industry, founded_year, headquarters, employee_count, is_public, stock_ticker, company_age, company_size_category, embedding`

The export must satisfy all the following conditions:

1. Article category is `AI_ML` OR company industry is `AI_ML`.
2. Publication date is on or after January 1, 2022.
3. Publication date is before January 1, 2025.
4. ARR is valid.
5. ARR is strictly greater than USD 50 million.

Records with ARR equal to USD 50 million must be excluded.

### FR-013 — Semantic Embedding Generation

The system must generate semantic embeddings for articles using their title and summary.

Requirements:

- Use Sentence Transformers or an equivalent embedding model.
- Default model: `sentence-transformers/all-MiniLM-L6-v2`.
- Store the model name and version.
- Store the embedding dimension.
- Generate embeddings for all valid articles, not only AI-related articles.
- Avoid regenerating embeddings when the input content and model version have not changed.

`model_version` is the pinned model revision stored next to `MODEL_NAME` in `rules/embeddings.py`. For `sentence-transformers/all-MiniLM-L6-v2` that revision is `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`. The sentence-transformers package version is not the model version. A reused row keeps the stored `generated_at`. A vector that fails validation is omitted from `article_embeddings` and written to `dead_letters` with `phase = gold`, `dataset = article_embeddings`, and `reason_code` `INVALID_EMBEDDING`. A run with no invalid vectors deletes that slice and inserts nothing.

### FR-014 — Semantic Article Search

The system must provide:

`find_similar_articles(query_text, top_k=5, filters=...)`

The function is a read. It may return the small ranked list. It is not a pipeline job.

The function must:

1. Generate an embedding for the query.
2. Compare it against stored article embeddings joined to `dim_article` and `dim_company`.
3. Apply structured filters from FR-016 before ranking.
4. Calculate cosine similarity with DuckDB `array_cosine_similarity`.
5. Return the most relevant articles.
6. Return similarity scores.
7. Support configurable result limits. `top_k` defaults to 5.
8. Accept a stored article embedding as the query through `find_similar_to_article(warehouse_path, article_id, top_k=5, filters=...)`. That path does not call the embedding model and excludes the source article.

### FR-015 — Similar Article Recommendations

The system must calculate the three most similar articles for each article.

Requirements:

- Exclude the article itself from its recommendations.
- Return up to three recommendations.
- Rank recommendations by cosine similarity.
- Preserve the recommended article identifiers and similarity scores.

A gold job writes `top_similar_articles` in `data/30_gold/warehouse.duckdb` and `data/30_gold/exports/top_similar_articles.csv`. Each row is a source article id, a rank from 1 to 3, the recommended article id, and the cosine score. The task runs after embeddings and before the AI export.

### FR-016 — Structured and Semantic Filtering

The system must support structured filters combined with semantic search.

Supported filters include:

- Publication date.
- Category.
- Company industry.
- Company name.
- ARR threshold.
- Company size.

The system must apply structured filters before semantic ranking when executing hybrid searches.

`ai_related` keeps an article when `category` is `AI_ML` or company `industry` is `AI_ML`, without requiring both. `minimum_arr_usd` keeps `arr_usd` greater than or equal to the cutoff. `arr_greater_than` keeps `arr_usd` strictly greater than the cutoff, so an amount equal to the cutoff is excluded. `published_from` and `published_to` are inclusive.

### FR-017 — Data Exports

The system must generate CSV exports for the modeled datasets, including:

- `dim_company.csv`
- `dim_article.csv`
- `fact_arr_observation.csv`
- `article_embeddings.csv`
- `ai_articles_enriched.csv`
- `latest_arr.csv`
- `quarterly_arr.csv`
- `top_similar_articles.csv`

Modeled CSVs are written under `data/30_gold/exports/`. The unresolved-name report is `data/dlq/exports/unresolved_company_names.csv`. Additional operational or data quality reports may be generated. The AI export date window and the $50 million cutoff are consumer filters, not dead-letter rows.

### FR-018 — Idempotent Processing

Repeated pipeline executions using unchanged input data must not create duplicate records.

Requirements:

- Use deterministic identifiers.
- Use stable business keys.
- Implement insert/update behavior.
- Detect unchanged source records.
- Preserve historical ARR observations without duplication.
- Regenerate derived data only when necessary.

`dim_company`, `dim_date`, and `dim_article` are replaced from the current snapshot. `fact_arr_observation` merges on `observation_id` unless the run asks for a full refresh. Reused embeddings keep `generated_at` when the content hash and model revision are unchanged.

### FR-019 — Data Quality Reporting

The system must report:

- Total source records.
- Successfully processed records.
- Invalid records.
- Missing revenue records.
- Invalid revenue records.
- Missing publication dates.
- Invalid publication dates.
- Matched companies.
- Ambiguous company matches.
- Unmatched companies.
- Generated ARR observations.
- Generated embeddings.

Critical structural errors must fail the pipeline. Record-level quality issues must be reported and handled according to their severity.

### FR-020 — Data Lineage

The system must maintain traceability between source files, transformations, modeled datasets, and exports.

Requirements:

- Identify the source dataset for each processing stage.
- Associate processing operations with a batch identifier.
- Record input and output datasets.
- Record execution status.
- Integrate with OpenLineage.
- Expose lineage metadata through Marquez.

Marquez shows that lineage only when the pipeline runs in Docker Compose with `AIRFLOW__OPENLINEAGE__TRANSPORT` pointed at Marquez. A test can deliver one run event, built from a task's declared inlet and outlet assets, to a local transport and check the dataset names and run id. Declared assets include `gold.top_similar_articles` and `dlq.dead_letters`.

---

## 3. Non-Functional Expectations

The following expectations describe the operational qualities of the solution.

| ID | Requirement |
|---|---|
| NFR-001 | The pipeline must be reproducible using the provided input files. |
| NFR-002 | Processing must be deterministic for unchanged inputs and configuration. |
| NFR-003 | Business rules must be independently testable. |
| NFR-004 | Invalid records must be traceable and explainable. |
| NFR-005 | The solution must support incremental and full-refresh execution modes. |
| NFR-006 | The system must support future processing-engine migration. |
| NFR-007 | Data outputs must use documented schemas. |
| NFR-008 | Pipeline execution must be observable through logs and lineage metadata. |

---

## 4. Acceptance Criteria

The solution will be considered functionally complete when:

1. Both source files are ingested successfully.
2. Revenue values are normalized according to the defined currency rules.
3. Publication dates are standardized.
4. Categories are normalized.
5. Companies are matched and enriched.
6. Ambiguous and unmatched companies are reported.
7. ARR observations are generated only for valid ARR records.
8. Latest and quarterly ARR views are available.
9. The AI article export follows the exact filtering requirements.
10. Article embeddings are generated and persisted.
11. Semantic similarity search returns ranked results.
12. Similar article recommendations exclude the source article.
13. All required CSV exports are generated.
14. Repeated executions do not create duplicate records.
15. Data lineage and quality metrics are available.

---

## 5. Out of Scope

The initial implementation does not require:

- Real-time streaming ingestion.
- Production-scale distributed processing.
- A cloud-hosted production warehouse.
- A production-grade vector database.
- A machine-learning training pipeline.
- Automatic correction of ambiguous company matches without review.
- A user-facing web application.
- Delta Lake and Unity Catalog. Both stay deferred. They do not supply the unresolved-name report, similarity search, or delivery of OpenLineage events to Marquez. The warehouse remains DuckDB. A later engine swap is a new implementation of the existing jobs, with contract tests.

These capabilities may be introduced in future iterations.