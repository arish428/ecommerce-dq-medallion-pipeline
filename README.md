# E-commerce Medallion Pipeline (PySpark + Airflow)

[![CI](https://github.com/arish428/ecommerce-dq-medallion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/arish428/ecommerce-dq-medallion-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5-orange)
![License](https://img.shields.io/badge/license-MIT-green)

A production-style **bronze / silver / gold** pipeline for e-commerce data. It has a
**config-driven data-quality engine**, a **quarantine table** for bad rows, a **DQ gate**
that stops bad runs before they reach reporting, a **star schema** in Gold, an **Airflow DAG**,
tests and CI.

Most tutorials stop when data lands in the warehouse. This project focuses on the question
that matters in production: **what happens when the data is wrong?**

![Architecture](docs/architecture.png)

---

## Highlights

| | |
|---|---|
| **Bronze** | Raw CSVs landed as strings with lineage columns (`_ingested_at`, `_source_file`, `_batch_id`). Never drops a row. |
| **Silver** | Trim, cast, normalise casing, parse 4 timestamp formats, de-duplicate on primary key (latest ingestion wins). |
| **DQ engine** | Rules live in [`config/dq_rules.yaml`](config/dq_rules.yaml): `not_null`, `regex`, `range`, `accepted_values`, `foreign_key`, `expression`. Each rule has a severity: `error` quarantines the row, `warn` keeps it and counts the failure. |
| **Quarantine** | Failed rows are kept with `dq_failed_rules` (the list of rules each row broke), `dq_run_id` and `quarantined_at`. Nothing is silently dropped. |
| **DQ gate** | Per-rule metrics are written to `dq_results/`. The run fails if any `error` rule exceeds the allowed failure rate (default 10%). |
| **Gold** | Star schema: `fact_sales` (grain: order line) with `dim_customer`, `dim_product` and `dim_date`, plus `agg_daily_sales`. Deterministic `xxhash64` surrogate keys make reruns idempotent. |
| **Orchestration** | Airflow DAG: `bronze_ingest → silver_clean_and_validate → dq_gate → gold_star_schema`. |
| **Quality** | 12 pytest tests (rule types, transforms, end-to-end referential integrity), ruff lint, and GitHub Actions on Python 3.10–3.12. |

## Sample run

The generator injects realistic problems: missing keys, invalid emails, negative prices,
unknown statuses, orphan foreign keys, unparsable and future dates, and duplicates.

```
Bronze rows: customers 504 | products 90 | orders 3005 | order_items 7462

DQ customers    email_format        error  failed=10   (2.0%)
DQ products     price_positive      error  failed=1    (1.1%)
DQ orders       customer_exists     error  failed=88   (2.9%)
DQ orders       status_valid        error  failed=20   (0.7%)
DQ order_items  quantity_positive   error  failed=74   (1.0%)
DQ order_items  product_exists      error  failed=131  (1.8%)
...
DQ gate passed (threshold 10%)

Gold rows: fact_sales 6947 | dim_customer 490 | dim_product 89 | dim_date 300
```

| Table | Bronze | Silver (valid) | Quarantine |
|---|---:|---:|---:|
| customers | 504 | 490 | 11 |
| products | 90 | 89 | 1 |
| orders | 3,005 | 2,876 | 124 |
| order_items | 7,462 | 6,947 | 515 |

(The remaining Bronze rows are duplicates removed in Silver.)

Quarantined rows show exactly why they failed:

```
+--------+-----------+---------+--------------------------------------+
|order_id|customer_id|status   |dq_failed_rules                       |
+--------+-----------+---------+--------------------------------------+
|O000016 |C99999     |delivered|[customer_exists]                     |
|O000059 |C00002     |placed   |[customer_exists, order_not_in_future]|
+--------+-----------+---------+--------------------------------------+
```

> **Cascading quarantine:** foreign keys are checked against the *valid* Silver parent table.
> If a customer is quarantined (for example, an invalid email), that customer's orders are
> quarantined too, so Gold never contains orphan facts.

## Quick start

Requirements: Python 3.10+ and Java 17 (for Spark).

```bash
git clone https://github.com/arish428/ecommerce-dq-medallion-pipeline.git
cd ecommerce-dq-medallion-pipeline
python -m venv .venv && source .venv/bin/activate
make install      # pip install -e ".[dev]"
make run          # generate sample data + run bronze → silver → DQ gate → gold
make test         # 12 tests
```

Run individual layers (this is how the Airflow DAG calls them):

```bash
python -m medallion.run --layer bronze
python -m medallion.run --layer silver
python -m medallion.run --layer dq_gate --max-error-rate 0.10
python -m medallion.run --layer gold
```

Output is written to `data/` as Parquet:

```
data/
├── raw/          generated CSVs
├── bronze/       raw + lineage columns
├── silver/       cleaned, validated rows
├── quarantine/   failed rows + reasons
├── dq_results/   per-rule metrics per run (JSON)
└── gold/         dim_customer, dim_product, dim_date, fact_sales, agg_daily_sales
```

## Adding a data-quality rule

No code changes are needed. Add a rule to `config/dq_rules.yaml`:

```yaml
orders:
  rules:
    - name: channel_known
      type: accepted_values
      column: channel
      values: [web, mobile_app, marketplace]
      severity: warn
```

## Airflow

Copy or symlink `dags/ecommerce_medallion_dag.py` into your Airflow `dags/` folder and set
the Airflow Variable `medallion_project_dir` to this repo's path on the worker. The `dq_gate`
task has `retries=0` on purpose, because a data-quality breach needs a human, not a retry.

## Project structure

```
├── config/dq_rules.yaml           # all DQ rules, per table
├── dags/ecommerce_medallion_dag.py
├── docs/architecture.png
├── scripts/generate_sample_data.py
├── src/medallion/
│   ├── bronze.py                  # raw ingest + lineage
│   ├── silver.py                  # cleaning, dedup, DQ orchestration
│   ├── dq_engine.py               # rule engine, quarantine split, metrics
│   ├── gold.py                    # star schema + aggregate
│   └── run.py                     # CLI + DQ gate
├── tests/                         # unit + end-to-end tests
└── .github/workflows/ci.yml
```

## Design decisions

- **Quarantine over fail-fast.** One bad row shouldn't block the morning report. Bad rows are
  isolated and explained, and the DQ gate still stops the run if quality drops past a threshold.
- **Everything is a string in Bronze.** Typing happens in Silver, where failures become DQ
  results instead of ingestion crashes.
- **Rules as config.** Data owners can review and change rules without touching Spark code.
- **Idempotent reruns.** Overwrite semantics and deterministic surrogate keys mean a rerun
  gives the same Gold tables.

## Running on Databricks / Microsoft Fabric

The code is plain PySpark. To run it on a lakehouse, replace `.parquet(...)` reads and writes
with Delta (`.format("delta")`) or `saveAsTable`, and point `--data-dir` at your lakehouse
path. The DQ engine and transforms work unchanged.

## License

MIT, see [LICENSE](LICENSE).
