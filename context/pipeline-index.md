# Pipeline index

What each module does, and the rule it applies. Examples are rows from the 2026-12-05 batch under `data/`. Silver holds 750 articles and 21 companies. Gold holds 558 ARR facts, 121 AI-export rows, and 28 unresolved company names.

Business rules and acceptance criteria stay in [`functional_requirements.md`](functional_requirements.md). Job inputs, outputs, and return values stay in [`../src/README.md`](../src/README.md). Model grain and lineage stay in [`architecture.md`](architecture.md).

One job writes one dataset. Pandas stays inside the engine. Airflow only calls the job.

## Modules

| Layer | Module | What it does |
|---|---|---|
| Ingest | `jobs/bronze_articles.py` | Reads one `tech_news.csv` partition and writes `articles.parquet`. Returns paths, counts, and a checksum. |
| Ingest | `jobs/bronze_companies.py` | Reads `company_metadata.json`. The object key becomes `company_name`. Writes only `companies.parquet`. |
| Ingest | `jobs/bronze_conversion_rates.py` | Reads `conversion_rates.json`. Writes one bronze row per rate pair, with dividend and divisor. |
| Ingest | `engines/pandas_bronze.py` | Pandas writer. Keeps source text, adds lineage columns, and sends a bad record to reject Parquet. |
| Ingest | `schemas/source_files.py` | Expected file shape. A file that does not match raises `SourceStructureError` and writes no Parquet. |
| Ingest | `contracts/ingest.py` | `IngestStats` is paths, counts, checksum, and time. Callers never receive rows. |
| Ingest | `dags/yipitdata_pipeline.py` | One DAG. Bronze can run together. Silver companies finish before silver articles. Gold tasks run one after another. |
| Ingest | `lineage/lineage_config.py` | OpenLineage asset names for each dataset. The DAG declares inlets and outlets. It holds no business rules. |
| Silver | `jobs/silver_articles.py` | Upserts articles in `silver.duckdb` by `article_id`. Reads bronze articles and that day's rates. |
| Silver | `jobs/silver_companies.py` | Upserts companies. Attaches aliases from `company_aliases.csv`. A name missing from the catalog fails the job. |
| Silver | `engines/silver_blocks.py` | Calls the single-value rules: revenue, date status, category, industry, size, and the category-only AI flag. |
| Silver | `rules/revenue.py` | Parses one revenue string to an integer USD amount and a status. Missing stays null. |
| Silver | `rules/dates.py` | Classifies a date after ISO, then day-first parsing. Year, quarter, and month are not stored on the article. |
| Silver | `rules/categories.py` | Maps a label onto the taxonomy. The original label is kept. An unknown label stays unmapped. |
| Silver | `rules/conversion_rates.py` | USD rate is dividend / divisor for USD, EUR, GBP, and JPY. A zero divisor fails. |
| Gold | `jobs/gold_companies.py` | Replaces `dim_company` from the silver company snapshot. One row per company. |
| Gold | `jobs/gold_dates.py` | Builds `dim_date`. Year, quarter, and month live here, joined later by publication date. |
| Gold | `jobs/gold_articles.py` | Builds `dim_article`. Matches the company, then fills age and size. Unresolved names go to the dead-letter file. |
| Gold | `rules/companies.py` | Match order is exact key, alias, slash consensus, then RapidFuzz. Ambiguous names get no company id. |
| Gold | `rules/enrichment.py` | Age is publication year minus founded year. Size bands are Small, Medium, and Large. |
| Gold | `jobs/gold_arr_observations.py` | Writes one fact row per valid ARR. Merges on `observation_id`. Builds latest and quarterly views. |
| Gold | `rules/arr.py` | A fact exists only when status is `VALID` and the USD amount is present. The id is the hash of `article_id`. |
| Search | `jobs/gold_embeddings.py` | Stores one 384-float vector per article. Skips regeneration when the text hash and model revision match. |
| Search | `rules/embeddings.py` | Embedding text is title, a period, then summary. Model revision is pinned next to the model name. |
| Search | `jobs/gold_similar_articles.py` | Writes the top three other articles for every article, with rank and cosine score. |
| Search | `engines/similar_articles.py` | Read path. Embeds a query, applies filters, then ranks with DuckDB `array_cosine_similarity`. |
| Search | `jobs/gold_ai_articles.py` | Writes `ai_articles_enriched.csv`. Filters are consumer rules, not dead letters. |
| Search | `rules/ai_articles.py` | Keeps AI category or industry, dates in 2022–2024, and ARR strictly above 50 million USD. |

## Rules on a real row

Amounts below are the integers stored for this batch. Source files are `tech_news.csv`, `company_metadata.json`, and `conversion_rates.json` for 2026-12-05, plus `silver.duckdb`, `warehouse.duckdb`, and `ai_articles_enriched.csv`.

### Ingest

**Keep source text** (`pandas_bronze`). Bronze stores the original string. Empty revenue stays empty. ART0001 revenue is blank and `published_date` stays `21 Feb 2020`. This batch wrote 750 article rows and no `articles_rejects.parquet`.

**Flatten company JSON** (`bronze_companies`). The JSON key is `company_name`. Nested fields stay as given. Scale AI keeps `founded_year` 2003, `employee_count` 23379, headquarters Berlin, and industry `AI/ML`.

**Rate pairs** (`conversion_rates`). Each pair is dividend divided by divisor. USD per yen uses divisor 150. `EUR_USD` is 1.10 / 1.00. `GBP_USD` is 1.27 / 1.00. `JPY_USD` is 1.00 / 150.00.

### Silver

**Missing revenue** (`rules/revenue.py`). Blank revenue is `MISSING`. The amount is null, never zero. ART0001 stays in the article table with `arr_usd` null. It is absent from the fact and recorded as `MISSING_ARR`.

**Undisclosed revenue** (`rules/revenue.py`). `N/A`, undisclosed, and unavailable are `UNDISCLOSED`. The fact treats that as invalid ARR. ART0012 revenue `N/A` and ART0005 `Not disclosed` have null ARR. Both are dead letters with reason `INVALID_ARR`. 126 rows share that reason.

**Currency to integer USD** (`rules/revenue.py`). Amount times the rate, then round half up to an integer. ART0002 `£244,094,488 × 1.27 = 309,999,999.76`, stored as 310,000,000. ART0010 `€1,254,545,455 × 1.10` ends in `.5` and becomes 1,380,000,001. ART0021 `¥360,000,000,000 / 150 = 2,400,000,000`.

**Revenue range** (`rules/revenue.py`). A two-sided range uses the midpoint. Both sides must share a currency. ART0036 `$38475.0M - $42525.0M` becomes 40,500,000,000 USD.

**Publication date** (`rules/dates.py`). ISO first. Other values are day-first, and fall through when that month is impossible. ART0010 `2022-11-05` is 5 Nov 2022. ART0002 `02/23/2023` cannot be day 23 of month 2, so it is 23 Feb 2023. ART0566 `03-09-2023` is 3 Sep 2023. All 750 dates in this batch are `VALID`.

**Category map** (`rules/categories.py`). Equivalent labels share one code. The source label is kept beside it. ART0001 `Financial Technology` becomes `FINTECH`. ART0002 `Software` becomes `SAAS_SOFTWARE`. ART0036 `AI/ML` and ART0566 `AI & ML` both become `AI_ML`. Every article in this batch mapped.

**AI flag on silver** (`silver_blocks`). The silver flag looks at the article category only. Industry is applied later. ART0001 category is `FINTECH`, so `is_ai_related` is false, even though Scale AI's industry is `AI_ML`. 161 articles are true on category alone.

### Gold

**Calendar parts** (`gold_dates`). Year, quarter, and month are columns on `dim_date`, not on the silver article. ART0036 published 5 Sep 2023 joins `dim_date` as year 2023, quarter 3, month 9.

**Exact company key** (`rules/companies.py`). Match key drops spacing, punctuation, a leading `the`, and trailing legal forms. Score 100. ART0566 `Data Robot` matches DataRobot by `EXACT` at 100 and receives the same company id. Age is 11 (2023 − 2012).

**Alias** (`rules/companies.py`). After the canonical name, an alias on the same key matches at 100. ART0503 source name `AWS` matches Amazon Web Services by `ALIAS`. 21 articles match this way, including `Microsoft Azure`.

**Slash name** (`rules/companies.py`). A slash name matches only when every part is the same company. Otherwise fuzzy runs on the whole string. ART0589 `The Boring Company / SpaceX` does not agree on one company. Fuzzy score 90 sits in the 85–94 review band, so status is `AMBIGUOUS` and `company_id` is null.

**Fuzzy cutoff** (`rules/companies.py`). 95 and above can match, and only when a second candidate is below 95. 85–94 stays ambiguous. Below 85 is unmatched. ART0545 `xAI` scores 72, so it is `UNMATCHED` with no company id, age, or size. Its `€163,636,364` still becomes 180,000,000 and a fact row. 25 names are unmatched. The three ambiguous rows are the Boring Company / SpaceX articles.

**Company age** (`rules/enrichment.py`). Age is publication year minus founded year. Missing years, or an article before founding, stay null. ART0001 is 2020 − 2003 = 17. ART0012 Cloudflare is 2022 − 1998 = 24. ART0545 has no match, so age is null.

**Company size** (`rules/enrichment.py`). Under 10,000 is Small. 10,000–30,000 is Medium. Above 30,000 through 999,999,999 is Large. Missing or absurd counts are null. Cloudflare has 4,422 employees and is Small. Scale AI has 23,379 and is Medium. Snowflake has 49,545 and is Large. This catalog is 3 Small, 12 Medium, and 6 Large.

**ARR fact** (`rules/arr.py`). One valid article produces one observation. Invalid and missing revenue stay on the article and skip the fact. 558 `VALID` rows became facts. ART0001 is not among them. ART0545 is, with no company id. `observation_id` is the hash of the article id.

**Latest ARR** (`gold_arr_observations`). Latest is the newest observation date, not the largest amount. OpenAI's newest row is ART0582 on 3 Dec 2024 at 2,250,000,000. An earlier row, ART0711 on 2 Oct 2024, is 4,050,000,000. `latest_company_arr` keeps 2.25 billion.

**Quarterly ARR** (`gold_arr_observations`). Each company-quarter keeps the latest observation. Amounts are not summed. OpenAI 2024 Q4 has 4.05B, 4.05B, and 2.25B (sum 10.35B). `quarterly_company_arr` keeps ART0582 on 3 Dec 2024 at 2.25B.

### Search

**Embedding** (`rules/embeddings.py`). Every article is embedded, not only AI articles. A non-finite or wrong-length vector is dropped. 750 vectors, dimension 384, model `sentence-transformers/all-MiniLM-L6-v2`, revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`. ART0036 text is `NVIDIA Launches New AI-Powered Product. Major partnership validates technology and opens new revenue opportunities.`

**Top three similar** (`gold_similar_articles`). Each article gets three others, ranked by cosine. The article itself is excluded. ART0036 ranks ART0214 at 1.0 (same title), ART0066 `NVIDIA Unveils Next-Generation Platform` at 0.8031, and ART0411 at 0.7841. No row recommends itself. 750 × 3 rows.

**AI export** (`rules/ai_articles.py`). Category or industry is `AI_ML`, the date is in 2022–2024, and ARR is valid and above 50,000,000. 121 rows in `ai_articles_enriched.csv`. ART0036 qualifies on category `AI_ML` and 40.5B. ART0029 is `DATA_ANALYTICS` but NVIDIA's industry is `AI_ML`, so it is included. ART0001 is out: date 2020 and missing ARR. ART0002 is valid ARR but category `SAAS_SOFTWARE` and industry is not `AI_ML`.
