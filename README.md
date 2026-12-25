# 🛒 E-commerce Lakehouse on Databricks

An incremental data pipeline that turns raw e-commerce JSON files (orders, customers, products) into clean, business-ready tables, using the **Medallion Architecture** (Bronze → Silver → Gold).

**Stack:** Databricks · PySpark · Spark SQL · Delta Lake · Auto Loader · Unity Catalog

## 🎯 The problem

E-commerce data often arrives as raw JSON files. Files can be sent twice, values can have the wrong type, and it is hard to know which numbers to trust.

This project puts the data in one place and cleans it step by step. Every row can be traced back to its source file, and rejected rows are kept, not lost.

## 🏗️ Architecture

```mermaid
flowchart LR
    A["JSON files<br/>(Unity Catalog volume)"] -->|Auto Loader| B["🥉 Bronze<br/>raw rows + lineage"]
    B -->|"cast, deduplicate, validate, MERGE"| C["🥈 Silver<br/>clean tables"]
    B -->|invalid rows| Q["⚠️ Quarantine"]
    C -->|"join + aggregate"| D["🥇 Gold<br/>business tables"]
```

| Layer | What happens | Tables |
|---|---|---|
| 🥉 **Bronze** | Loads only new files. Keeps the data as it arrived, and adds the source file, ingestion date and load time | `orders`, `customers`, `products` |
| 🥈 **Silver** | Fixes data types, keeps the newest row per key, checks the rules, then upserts | same 3 tables, plus one `_quarantine` table each |
| 🥇 **Gold** | Joins and aggregates for reporting | `daily_sales`, `product_performance`, `customer_360` |

## ✨ Key features

- **Incremental loading:** Auto Loader remembers which files it has read, so each run loads only new ones.
- **Safe reruns:** Silver uses `MERGE` on the business key. Running the same day twice updates rows instead of duplicating them.
- **Data quality rules:** the rules for each table live in one config (for example `total_amount >= 0`, or an email must contain `@`). Rows that fail go to quarantine.
- **Backfill by date:** type a date in the notebook widget to reprocess that day.
- **Schema evolution:** new columns in the source files can be added to the tables.
- **Layer checks:** a final notebook compares files, Bronze, Silver and Gold, and fails the run if the numbers don't match.
- **Delta maintenance:** table history, time travel, liquid clustering, `OPTIMIZE` and `VACUUM`.

## 📂 Notebooks

| Notebook | Role |
|---|---|
| [`00_setup`](production/00_setup.py) | Creates the schemas, volumes and folders |
| [`01_bronze_ingestion`](production/01_bronze_ingestion.py) | Loads new JSON files into Bronze |
| [`02_silver_transform`](production/02_silver_transform.py) | Cleans, validates and merges into Silver |
| [`03_gold_models`](production/03_gold_models.py) | Builds the Gold tables |
| [`04_delta_features`](production/04_delta_features.py) | Delta history and maintenance |
| [`99_checks`](production/99_checks.py) | Checks the data between layers |

## 🚀 How to run

1. Import the notebooks from `production/` into Databricks (designed for Free Edition, serverless).
2. Run `00_setup` once.
3. Upload your JSON files to `/Volumes/workspace/landing/raw/<table>/ingestion_date=YYYY-MM-DD/`.
4. Run `01` → `02` → `03`, then `99_checks`.

The sample data is not included in this repo. More detail: [implementation guide](docs/implementation-guide.md).

## 🚧 Status

Work in progress. Next step: load the order items table and align the Gold models and checks with the Silver column names.

---

*Learning project: I started from an S3 + Parquet data lake exercise and rebuilt it with Databricks tools.*
