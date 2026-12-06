---
name: pandas-data-engineering
description: Data engineering best practices for writing, refactoring, and reviewing pandas pipelines. Use when building data transformations, optimizing DataFrame memory or speed, enforcing schemas with Pandera, or writing unit tests for pandas code.
---

# Pandas Data Engineering Guidelines

Treat pandas DataFrames as immutable data structures. Prioritize vectorized operations, strict schema enforcement, and modular, testable transformations over ad-hoc scripting.

## 1. Ingestion & Memory Optimization
- **Enforce explicit `dtype` schemas on read.** Never rely on automatic type inference for CSV/JSON ingestion; pass an explicit `dtype` dictionary and `parse_dates` list to prevent memory-heavy `object` or `int64` defaults.
- **Prefer Parquet with PyArrow.** Default to `pd.read_parquet(..., engine="pyarrow")` and `.to_parquet(..., engine="pyarrow")` over CSVs to preserve schemas, reduce I/O, and compress storage.
- **Cast low-cardinality strings to `category`.** Convert repeated string columns (e.g., status codes, tiers, regions) to `category` to reduce RAM usage.
- **Filter early.** Pass `usecols` and `filters` during file reads so only required columns and partitions enter memory.
- **Stream oversized datasets.** When inputs approach RAM limits, iterate using `chunksize` in `read_csv` or `read_sql` rather than loading the full dataset at once.

## 2. Vectorization & Execution Speed
- **Ban row-by-row iteration.** Never use `.iterrows()` or `.itertuples()`. Avoid `.apply(..., axis=1)` unless no vectorized alternative exists.
- **Use vectorized NumPy and pandas operations.** Replace conditional loops with boolean masking, `np.where()`, or `np.select()`.
- **Use native accessors.** Always use `.str` for string manipulation and `.dt` for datetime extraction instead of Python `lambda` functions.

## 3. Pipeline Structure & Immutability
- **Compose pipelines with method chaining.** Build transformations as linear chains of pure functions using `.pipe()`, `.assign()`, and `.query()` instead of mutating intermediate variables.
- **Never use `inplace=True`.** Always return new DataFrames to prevent `SettingWithCopyWarning` bugs and preserve method-chaining compatibility.
- **Validate join cardinality.** Always pass the `validate` argument to `pd.merge()` (`"one_to_one"`, `"one_to_many"`, or `"many_to_one"`) to fail fast on unintended many-to-many cartesian explosions.

## 4. Data Quality, Testing & Scaling Boundaries
- **Enforce boundary schemas.** Validate inputs and outputs of pipeline stages using `pandera` (`DataFrameSchema` or `@pa.check_types`) to catch nullability, type, and range violations early.
- **Write isolated `pytest` unit tests.** Structure transformation functions to accept a `pd.DataFrame` and return a `pd.DataFrame`, and test edge cases (empty DataFrames, all-null columns, duplicate join keys).
- **Flag engine limits.** If a pipeline routinely processes >5–10 GB in memory or requires heavy multi-table joins, recommend migrating the step to Polars, DuckDB, or PySpark.

## Preferred Pattern Example

```python
import numpy as np
import pandas as pd
import pandera.pandas as pa
from pandera.typing import DataFrame, Series


class CleanOrderSchema(pa.DataFrameModel):
    order_id: Series[str] = pa.Field(unique=True)
    status: Series[pd.CategoricalDtype]
    net_amount: Series[float] = pa.Field(ge=0.0)


def filter_valid_orders(df: pd.DataFrame) -> pd.DataFrame:
    return df.query("status != 'cancelled' and gross_amount > 0")


def add_net_amount(df: pd.DataFrame, tax_rate: float) -> pd.DataFrame:
    return df.assign(
        net_amount=lambda d: np.round(d["gross_amount"] * (1.0 - tax_rate), 2),
        status=lambda d: d["status"].astype("category"),
    )


@pa.check_types
def transform_orders(raw_df: pd.DataFrame, tax_rate: float = 0.1) -> DataFrame[CleanOrderSchema]:
    return (
        raw_df.pipe(filter_valid_orders)
        .pipe(add_net_amount, tax_rate=tax_rate)
        .loc[:, ["order_id", "status", "net_amount"]]
    )
```
