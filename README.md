# E-commerce medallion pipeline (PySpark)

A batch pipeline that turns messy online-store exports into a clean star schema for BI. It follows the medallion pattern used on Databricks and Microsoft Fabric: **bronze** (raw), **silver** (clean and validated) and **gold** (business-ready).

![tests](https://github.com/arish428/ecommerce-medallion-pipeline/actions/workflows/ci.yml/badge.svg)

## Architecture

```
raw files                 bronze                 silver                          gold
(CSV / JSON)   ──►   Parquet + ingest   ──►   typed, trimmed,          ──►   fact_orders
orders               metadata               deduplicated                   dim_customer
customers                                   quality rules                  dim_product
products                                    │                              dim_date
                                            └─► orders_quarantine          mart_daily_sales
```

Orchestrated daily by an Airflow DAG: `bronze >> silver >> gold`.

## What each layer does

**Bronze** (`pipeline/bronze.py`): reads the source files as strings, adds `_source_file` and `_ingested_at`, and stores them as Parquet. No business logic, so raw data can always be replayed.

**Silver** (`pipeline/silver.py`):
- casts types (decimals for money, timestamps with safe parsing)
- trims and normalises text (`" COMPLETED "` → `completed`, emails to lower case)
- keeps the latest record per customer and drops duplicate orders
- runs data-quality rules and sends failing rows to `orders_quarantine` with the names of the rules they broke, so nothing is dropped silently

| Rule | Check |
|---|---|
| `order_id_not_null` | order has an ID |
| `order_ts_valid` | timestamp parses |
| `quantity_positive` | quantity > 0 |
| `unit_price_positive` | price > 0 |
| `status_known` | status is one of the expected values |
| `customer_exists` | customer is in the customer table |

**Gold** (`pipeline/gold.py`): a star schema (`fact_orders`, `dim_customer`, `dim_product`, `dim_date`) and `mart_daily_sales` with orders, units, revenue, customers and average order value per day and category. Cancelled and returned orders are kept in the fact table but excluded from revenue.

## Sample run

The generator creates 20,000 orders with deliberately bad records mixed in:

```
bronze done: {"orders": 20005, "customers": 502, "products": 12}
silver done: {"orders_valid": 20001, "orders_quarantined": 3,
              "failures_by_rule": {"order_ts_valid": 1, "quantity_positive": 1, "customer_exists": 1}}
gold done:   {"fact_orders": 20001, "dim_customer": 500, "dim_product": 12, "dim_date": 300, "mart_daily_sales": 900}
```

## Run it locally

Needs Python 3.10+ and Java 17+.

```bash
pip install -r requirements.txt
python -m pipeline.run --step all      # generate data, then bronze, silver, gold
python -m pytest -q                    # unit tests for silver and gold logic
```

Run a single layer with `--step bronze|silver|gold` and point to another location with `--data-dir`.

## Project layout

```
pipeline/
  generate_data.py   synthetic source files with dirty records
  bronze.py          raw ingestion
  silver.py          cleaning, deduplication, quality rules
  quality.py         rule engine and quarantine
  gold.py            star schema and sales mart
  run.py             CLI entry point
dags/                Airflow DAG
tests/               pytest tests for silver and gold
```

## Moving it to Databricks or Fabric

The transformations are plain PySpark, so they run unchanged in a notebook or job. Swap `.parquet(...)` for `.format("delta").save(...)` (or `saveAsTable`) to write Delta tables, and replace the Airflow DAG with a Databricks Workflow or Fabric pipeline if you prefer.

## Tech

Python · PySpark · Apache Airflow · Parquet · pytest · GitHub Actions
