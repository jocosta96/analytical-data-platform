# Ad hoc exploration

This folder is read-only SQL exploration. It reads `data/30_gold/warehouse.duckdb` and does not write it. The warehouse file must already exist. These notebooks do not run the pipeline.

Open a notebook from the repository root or from this folder. The first cell adds this directory to `sys.path` so `import explore` works.

| File | Use |
|---|---|
| [explore.py](explore.py) | `query`, `similar`, and `similar_article` |
| [arr.ipynb](arr.ipynb) | One company over time, latest and quarterly ARR, source article |
| [search.ipynb](search.ipynb) | Candidate SQL plus text, or a stored article embedding |
| [companies.ipynb](companies.ipynb) | Company list, match-status counts, unresolved names |

`query` runs SQL on the read-only warehouse. Bind values with `?` and a parameter list.

```python
import explore

explore.query(
    """
    SELECT company_id, arr_usd, observation_date
    FROM latest_company_arr
    LIMIT 3
    """
)
```

`similar` embeds the text with the same model the pipeline uses. The first call loads that model, which can take a while. Pass SQL that returns `article_id` to rank only those rows. Rankings stay on the pinned model revision. Drop a source article in that SQL when you need to (`WHERE article_id <> ?`).

```python
explore.similar(
    "enterprise AI revenue growth",
    """
    SELECT article.article_id
    FROM dim_article AS article
    LEFT JOIN dim_company AS company
        ON article.company_id = company.company_id
    WHERE (article.category = 'AI_ML' OR company.industry = 'AI_ML')
      AND article.published_date BETWEEN DATE '2022-01-01' AND DATE '2024-12-31'
      AND article.arr_usd > 50000000
    """,
    top_k=5,
)
```

`similar_article` uses the embedding already stored for that article, always excludes it, and does not load the model. Optional SQL restricts the candidates the same way.

```python
explore.similar_article("article-id", sql, top_k=5)
```

From the shell, without loading the embedding model:

```bash
uv run python -c "import sys; sys.path.insert(0, 'adhoc'); import explore; print(explore.query('SELECT company_id, arr_usd, observation_date FROM latest_company_arr LIMIT 3'))"
```

Install, pipeline commands, and inline warehouse examples stay in [README.md](../README.md). Where to change a job is in [humans_only/runbook.md](../humans_only/runbook.md).
