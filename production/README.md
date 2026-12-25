# E-commerce Lakehouse — PRODUCTION version (Databricks)

Rebuild of an S3 + boto3 + PySpark + Parquet data lake design from a learning project. Same medallion architecture — Databricks tools, production rules.

## What changed vs the original design

| Original | Production | Why |
|---|---|---|
| S3 folders for the zones | Unity Catalog schemas | permissions + audit per zone |
| boto3 upload | upload into a UC volume | governed landing zone |
| Parquet at paths | Delta tables | ACID, MERGE, time travel, schema evolution |
| partitionBy(year, month, day) | liquid clustering | no tiny date folders, layout can change |
| append into silver | MERGE on the key | reruns never duplicate |
| print warnings for bad rows | quarantine tables | nothing silently dropped |
| hardcoded paths | CONFIG cell per notebook | change names in one place |
| scripts run by hand | one Job: bronze → silver → gold | scheduled, retryable, monitored |

## Flow

```
JSON files → volume (landing)
  → 01_bronze: Auto Loader, new files only, + lineage columns
  → 02_silver: cast types, dedup, validate, MERGE (bad rows → quarantine)
  → 03_gold: daily_sales, product_performance, customer_360
```

## Files

| File | Input | Output |
|---|---|---|
| 00_setup | — | schemas, volumes, folders |
| 01_bronze_ingestion | JSON files in the volume | bronze tables |
| 02_silver_transform | bronze (one date) | silver tables + quarantine |
| 03_gold_models | silver | gold tables |
| 04_delta_features | all tables | maintenance + history runbook |
| 99_checks | all layers | reconciliation report |

## Run

1. `00_setup` once.
2. Upload JSON into `/Volumes/workspace/landing/raw/<table>/ingestion_date=YYYY-MM-DD/`.
3. Run `01` → `02` → `03` (or one Job with those 3 tasks, daily schedule).
4. `99_checks` after each run.

Reruns are safe at every layer.
Backfill one day: run `02` with widget `ingestion_date` = that day.
Reload everything: drop the bronze tables AND delete their checkpoints in
`/Volumes/workspace/landing/checkpoints/`, then rerun `01`.

## Retention

Landing + bronze: forever (backup). Silver: per compliance. Gold: current + Delta
history. Delta file history: 7 days (VACUUM).
