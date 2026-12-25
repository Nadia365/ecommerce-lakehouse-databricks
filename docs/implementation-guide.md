# Implementation guide — E-commerce Lakehouse on Databricks

This project rebuilds the "Data Lake with Medallion Architecture" design **the Databricks way**:
Unity Catalog schemas, Delta tables, and JSON files uploaded into a **volume** (no S3 bucket needed).
It runs on **Databricks Free Edition** (serverless compute).

---

## 1. Purpose

**Problem:** e-commerce data (orders, customers, products) arrives as raw JSON files. Teams use different copies,
there is no history, and nobody trusts the numbers.

**Goal:** one central platform where data moves through 3 zones, each with a clear job:

| Zone | What it holds | Rule | Who uses it |
|---|---|---|---|
| **Landing** (volume) | the JSON files exactly as uploaded | never edited, never deleted | engineers (audit, replay) |
| **Bronze** (tables) | the raw rows + where/when they came from | append only, no cleaning | engineers |
| **Silver** (tables) | cleaned rows: right types, no duplicates, validated | one row per business key (MERGE) | engineers, data scientists |
| **Gold** (tables) | business models: daily sales, product performance, customer 360 | rebuilt from silver | analysts, dashboards, ML |

**End result:** gold tables that feed a dashboard ("revenue per day per category") and ML features
("how much each customer spends").

**Processing type:** **daily incremental batch.** Each day, new files are uploaded and only those files are processed.
Bronze uses Auto Loader with `trigger(availableNow=True)`: it loads the new files, then stops.

---

## 2. Architecture

```
 JSON files (uploaded by you)
        │
        ▼
 LANDING  /Volumes/workspace/landing/raw/<table>/ingestion_date=YYYY-MM-DD/*.json
        │   Auto Loader (availableNow) — only new files
        ▼
 BRONZE   workspace.bronze.orders | customers | products        (raw rows + _source_file, _ingestion_date)
        │   clean, cast types, deduplicate, validate → MERGE  (bad rows → quarantine)
        ▼
 SILVER   workspace.silver.orders | customers | products        (+ workspace.silver.orders_quarantine)
        │   join + aggregate
        ▼
 GOLD     workspace.gold.daily_sales | product_performance | customer_360
```

**Mapping from the original AWS design**

| Original design (AWS) | This project (Databricks) |
|---|---|
| `s3://data-lake/bronze/...` raw JSON | volume `/Volumes/workspace/landing/raw/...` |
| `boto3.put_object` upload | upload files in the UI into the volume |
| folders bronze / silver / gold | schemas `workspace.bronze`, `workspace.silver`, `workspace.gold` |
| Parquet files at paths | Delta tables with names (`catalog.schema.table`) |
| `partitionBy(year, month, day)` | not needed for small data; optional `CLUSTER BY (order_date)` |
| `append` into silver | `MERGE` (safe to rerun, no duplicates) |
| scripts run by hand | one Databricks **Job**: bronze → silver → gold |

---

## 3. Where everything lives

| Object | Name |
|---|---|
| Catalog | `workspace` (default catalog in Free Edition) |
| Schemas | `landing`, `bronze`, `silver`, `gold` |
| Volume for raw files | `workspace.landing.raw` → `/Volumes/workspace/landing/raw` |
| Volume for checkpoints | `workspace.landing.checkpoints` → `/Volumes/workspace/landing/checkpoints` |

Raw files and checkpoints are in **two separate volumes**: raw files are business data, checkpoints are
the pipeline's internal memory. Deleting one must never delete the other by accident.

---

## 4. Input data (adjust to your files)

This guide uses simplified example fields. **Rename them in the code to match your JSON files.**

| Table | Key | Expected fields |
|---|---|---|
| orders | `order_id` | `order_id, customer_id, product_id, order_date, quantity, total, status` |
| customers | `customer_id` | `customer_id, name, email, country, signup_date` |
| products | `product_id` | `product_id, name, category, price` |

If your orders contain a **list of items** (one order → many products), add an `explode` step in silver
to get one row per item. See section 3.3 in Step 3.

---

## 5. Project structure (notebooks)

```
ecommerce-lakehouse-databricks/
├── README.md                     project overview
├── docs/implementation-guide.md  ← this file
└── production/                   Databricks notebooks (.py source format)
    ├── README.md                 short run guide
    ├── 00_setup.py               create schemas, volumes and folders
    ├── 01_bronze_ingestion.py    Auto Loader: new JSON files → bronze tables
    ├── 02_silver_transform.py    clean + validate + MERGE → silver tables (+ quarantine)
    ├── 03_gold_models.py         build gold tables from silver
    ├── 04_delta_features.py      history, time travel, OPTIMIZE, VACUUM
    └── 99_checks.py              row-count and quality checks between layers
```

**Rule:** build and check one layer at a time. Don't write all notebooks first.

---

## 6. Step-by-step implementation

### Step 0 — Setup (`00_setup`, SQL)

```sql
CREATE SCHEMA IF NOT EXISTS workspace.landing;   -- zone for raw files
CREATE SCHEMA IF NOT EXISTS workspace.bronze;    -- raw tables
CREATE SCHEMA IF NOT EXISTS workspace.silver;    -- cleaned tables
CREATE SCHEMA IF NOT EXISTS workspace.gold;      -- business tables

CREATE VOLUME IF NOT EXISTS workspace.landing.raw;          -- where you upload the JSON files
CREATE VOLUME IF NOT EXISTS workspace.landing.checkpoints;  -- Auto Loader's memory (schemas + progress)
```

Create one folder per table (Python cell):

```python
for t in ["orders", "customers", "products"]:                    # one folder per source table
    dbutils.fs.mkdirs(f"/Volumes/workspace/landing/raw/{t}")     # create it (no error if it exists)
```

---

### Step 1 — Upload the JSON files into the volume

Folder layout (one sub-folder per **upload day** = ingestion date):

```
/Volumes/workspace/landing/raw/
├── orders/ingestion_date=2026-12-10/orders_20261210.json
├── customers/ingestion_date=2026-12-10/customers_20261210.json
└── products/ingestion_date=2026-12-10/products_20261210.json
```

**In the UI:**
1. Left menu → **Catalog** → `workspace` → `landing` → **Volumes** → `raw`.
2. Open the folder `orders` → **Create directory** → name it `ingestion_date=2026-12-10` (use today's date).
3. Open it → **Upload to this volume** → choose your orders JSON file.
4. Repeat for `customers` and `products`.

**Why a date folder:** you can see when each file arrived, re-process one day (backfill), and
the date is saved on every bronze row (`_ingestion_date`).

**Check the file format first** (Python cell):

```python
print(dbutils.fs.head("/Volumes/workspace/landing/raw/orders/ingestion_date=2026-12-10/orders_20261210.json", 500))
# prints the first 500 characters of the file
```

- Each line is one object `{...}` → **JSON Lines** → `MULTILINE = "false"`
- The file starts with `[` or one object spans several lines → **JSON array / pretty JSON** → `MULTILINE = "true"`

---

### Step 2 — Landing → Bronze (`01_bronze_ingestion`, Python)

**What it does:** for each table, Auto Loader reads **only the files it has not loaded before**,
adds 3 tracking columns, appends to the bronze table, then stops.

```python
import pyspark.sql.functions as F

RAW = "/Volumes/workspace/landing/raw"            # where the JSON files are
CHK = "/Volumes/workspace/landing/checkpoints"    # Auto Loader's memory, one folder per table
MULTILINE = "true"                                # "true" for JSON arrays / pretty JSON, "false" for JSON Lines

def ingest_to_bronze(table):
    df = (spark.readStream.format("cloudFiles")                          # Auto Loader
          .option("cloudFiles.format", "json")                           # files are JSON
          .option("multiLine", MULTILINE)                                # how the JSON is written (see Step 1)
          .option("cloudFiles.inferColumnTypes", "true")                 # numbers as numbers, not all strings
          .option("cloudFiles.schemaLocation", f"{CHK}/bronze_{table}")  # save the detected schema here
          .load(f"{RAW}/{table}")                                        # watch this table's folder (all date sub-folders)
          .withColumn("_source_file", F.col("_metadata.file_path"))      # which file each row came from
          .withColumn("_ingestion_date",                                 # the date folder the file was in
                      F.regexp_extract(F.col("_metadata.file_path"),
                                       r"ingestion_date=(\d{4}-\d{2}-\d{2})", 1).cast("date"))
          .withColumn("_ingested_at", F.current_timestamp()))            # when it was loaded

    q = (df.writeStream
           .option("checkpointLocation", f"{CHK}/bronze_{table}")        # which files are done (one checkpoint per table)
           .option("mergeSchema", "true")                                # allow new columns to be added to the table
           .trigger(availableNow=True)                                   # load the new files, then stop (serverless OK)
           .toTable(f"workspace.bronze.{table}"))                        # append into the bronze Delta table
    q.awaitTermination()                                                 # wait until finished
    print(table, "→ rows read this run:", q.lastProgress["numInputRows"] if q.lastProgress else 0)

for t in ["orders", "customers", "products"]:
    ingest_to_bronze(t)
```

**Checks:**

```sql
SELECT _ingestion_date, _source_file, COUNT(*) AS rows      -- rows per file and day
FROM workspace.bronze.orders
GROUP BY _ingestion_date, _source_file;

SELECT COUNT(*) FROM workspace.bronze.orders
WHERE _rescued_data IS NOT NULL;                             -- rows with values that didn't fit the schema
```

**Rules for bronze:** append only. Never UPDATE or DELETE bronze rows. Bronze is your backup.

---

### Step 3 — Bronze → Silver (`02_silver_transform`, Python + SQL)

**What it does, for one ingestion date:**
1. Read that day's bronze rows.
2. Cast to the right types.
3. Remove duplicates (keep the latest row per key).
4. Split valid rows and invalid rows.
5. **MERGE** valid rows into silver (update if the key exists, insert if new).
6. Write invalid rows into a **quarantine** table, so nothing is lost silently.

**Parameter:** which ingestion date to process (empty = the latest date in bronze).

```python
import pyspark.sql.functions as F
from pyspark.sql import Window

dbutils.widgets.text("ingestion_date", "")                    # a text box at the top of the notebook
run_date = dbutils.widgets.get("ingestion_date")              # read its value
if run_date == "":                                            # empty → use the latest date in bronze
    run_date = (spark.table("workspace.bronze.orders")
                .agg(F.max("_ingestion_date")).first()[0]).isoformat()
print("Processing ingestion_date =", run_date)
```

#### 3.1 Orders

```python
bronze = (spark.table("workspace.bronze.orders")
          .filter(F.col("_ingestion_date") == run_date))      # only this day's rows

typed = (bronze
    .withColumn("order_id",    F.col("order_id").cast("string"))
    .withColumn("customer_id", F.col("customer_id").cast("string"))
    .withColumn("product_id",  F.col("product_id").cast("string"))
    .withColumn("order_date",  F.to_date("order_date"))               # text → date
    .withColumn("quantity",    F.col("quantity").cast("int"))
    .withColumn("total",       F.col("total").cast("decimal(10,2)"))  # money with 2 decimals
    .drop("_rescued_data"))

# Deduplicate: if the same order_id appears several times, keep the most recently loaded row.
w = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())
dedup = (typed.withColumn("rn", F.row_number().over(w))      # 1 = newest row for each order_id
              .filter("rn = 1").drop("rn"))

# Validation rule. coalesce(..., False) turns NULL into False: a row with a NULL field counts as invalid
# (without it, NOT NULL = NULL and the row would disappear from BOTH valid and invalid).
is_valid = F.coalesce(
    F.col("order_id").isNotNull() & F.col("customer_id").isNotNull() & F.col("product_id").isNotNull()
    & F.col("order_date").isNotNull() & (F.col("quantity") > 0) & (F.col("total") >= 0),
    F.lit(False))

valid   = dedup.filter(is_valid)
invalid = dedup.filter(~is_valid).withColumn("_quarantined_at", F.current_timestamp())

print("bronze rows:", bronze.count(), "| after dedup:", dedup.count(),
      "| valid:", valid.count(), "| invalid:", invalid.count())
```

**MERGE valid rows into silver** (safe to rerun: the same order is updated, never duplicated):

```python
if not spark.catalog.tableExists("workspace.silver.orders"):
    valid.limit(0).write.saveAsTable("workspace.silver.orders")   # first run: create an empty table with the right columns

valid.createOrReplaceTempView("orders_updates")                   # name the DataFrame so SQL can use it
spark.sql("""
    MERGE INTO workspace.silver.orders AS t
    USING orders_updates AS s
    ON t.order_id = s.order_id
    WHEN MATCHED THEN UPDATE SET *        -- order already in silver → replace with the new version
    WHEN NOT MATCHED THEN INSERT *        -- new order → add it
""")
```

**Quarantine invalid rows** (rerun-safe: first delete this day's quarantine rows, then add them again):

```python
Q = "workspace.silver.orders_quarantine"
if spark.catalog.tableExists(Q):
    spark.sql(f"DELETE FROM {Q} WHERE _ingestion_date = '{run_date}'")   # remove old copy of this day
    invalid.write.mode("append").saveAsTable(Q)
else:
    invalid.write.saveAsTable(Q)                                         # first run: create the table
```

#### 3.2 Customers and products — same pattern, different key

| Table | Key | Casts | Validation |
|---|---|---|---|
| customers | `customer_id` | `signup_date` → date | `customer_id` not null, `email` contains `@` |
| products | `product_id` | `price` → decimal(10,2) | `product_id` not null, `price >= 0`, `category` not null |

Copy section 3.1 and change: table name, key in `Window.partitionBy(...)` and in `ON t.<key> = s.<key>`,
the casts, and the `is_valid` rule.

#### 3.3 If orders contain a list of items

```python
items = (typed
         .withColumn("item", F.explode("items"))                     # one row per item in the list
         .select("order_id", "customer_id", "order_date",
                 F.col("item.product_id").alias("product_id"),
                 F.col("item.quantity").alias("quantity"),
                 F.col("item.price").alias("price")))
```
Then the silver key becomes (`order_id`, `product_id`).

**Silver checks:**

```sql
SELECT order_id, COUNT(*) FROM workspace.silver.orders
GROUP BY order_id HAVING COUNT(*) > 1;                  -- must return nothing (no duplicates)

SELECT COUNT(*) FROM workspace.silver.orders_quarantine
WHERE _ingestion_date = '2026-12-10';                   -- how many rows were rejected that day
```

---

### Step 4 — Silver → Gold (`03_gold_models`, SQL)

Gold tables are **rebuilt** from silver each run (`CREATE OR REPLACE`). Old versions stay in the Delta history.

```sql
-- 1. Daily sales per category (for the sales dashboard)
CREATE OR REPLACE TABLE workspace.gold.daily_sales AS
SELECT
  o.order_date,
  p.category,
  SUM(o.total)                  AS revenue,            -- money earned
  COUNT(DISTINCT o.order_id)    AS order_count,        -- number of orders
  COUNT(DISTINCT o.customer_id) AS unique_customers    -- number of different buyers
FROM workspace.silver.orders o
JOIN workspace.silver.products p ON o.product_id = p.product_id
GROUP BY o.order_date, p.category;

-- 2. Product performance (best / worst products)
CREATE OR REPLACE TABLE workspace.gold.product_performance AS
SELECT
  p.product_id, p.name, p.category,
  SUM(o.quantity)               AS units_sold,
  SUM(o.total)                  AS revenue,
  COUNT(DISTINCT o.customer_id) AS buyers
FROM workspace.silver.products p
LEFT JOIN workspace.silver.orders o ON o.product_id = p.product_id   -- LEFT: keep products never sold
GROUP BY p.product_id, p.name, p.category;

-- 3. Customer 360 (one row per customer, also usable as ML features)
CREATE OR REPLACE TABLE workspace.gold.customer_360 AS
SELECT
  c.customer_id, c.name, c.country, c.signup_date,
  COUNT(DISTINCT o.order_id)            AS total_orders,
  COALESCE(SUM(o.total), 0)             AS total_spent,
  ROUND(AVG(o.total), 2)                AS avg_order_value,
  MIN(o.order_date)                     AS first_order_date,
  MAX(o.order_date)                     AS last_order_date,
  DATEDIFF(current_date(), MAX(o.order_date)) AS days_since_last_order
FROM workspace.silver.customers c
LEFT JOIN workspace.silver.orders o ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.name, c.country, c.signup_date;
```

**Gold check:** `SUM(revenue)` in `gold.daily_sales` must equal `SUM(total)` in `silver.orders`
(for orders whose product exists).

---

### Step 5 — Delta Lake features (`04_delta_features`, SQL)

```sql
-- History: one row per change to the table (each MERGE, each load)
DESCRIBE HISTORY workspace.silver.orders;

-- Time travel: read the table as it was at version 0
SELECT COUNT(*) FROM workspace.silver.orders VERSION AS OF 0;

-- Undo a bad load: put the table back to an older version
RESTORE TABLE workspace.silver.orders TO VERSION AS OF 1;

-- Schema evolution in MERGE: new columns in the source are added to the table
MERGE WITH SCHEMA EVOLUTION INTO workspace.silver.orders AS t
USING orders_updates AS s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Layout: cluster by the column used in filters, then compact small files
ALTER TABLE workspace.silver.orders CLUSTER BY (order_date);
OPTIMIZE workspace.silver.orders;

-- Remove data files no longer used by any version older than 7 days
VACUUM workspace.silver.orders;
```

**Schema evolution test:** upload a new orders file with an extra field (for example `discount`).
Bronze: the Auto Loader run stops once with a schema-change message and saves the new schema → run it again,
the column is added, old rows get NULL. Silver: use `MERGE WITH SCHEMA EVOLUTION`.

---

### Step 6 — Automate with a Job

**Jobs & Pipelines → Create → Job**

| Task | Notebook | Depends on |
|---|---|---|
| `bronze` | `01_bronze_ingestion` | — |
| `silver` | `02_silver_transform` (parameter `ingestion_date`, empty = latest) | `bronze` |
| `gold` | `03_gold_models` | `silver` |

Trigger: **Scheduled** (for example daily at 07:00) or **File arrival** on `/Volumes/workspace/landing/raw/orders/`.
Compute: serverless.

---

## 7. Daily operation

**Add a new day of data:**
1. Upload the new files into `.../<table>/ingestion_date=<new date>/`.
2. Run the job (or notebooks 01 → 02 → 03).
3. Bronze reads only the new files, silver processes only that date, gold is rebuilt.

**Rerun the same day:** safe. Bronze skips files already loaded (checkpoint), silver MERGE updates
instead of duplicating, quarantine is replaced for that date, gold is rebuilt.

---

## 8. Retention policy

| Zone | Keep | Why |
|---|---|---|
| Landing files | forever (or per company policy) | original evidence, lets you rebuild everything |
| Bronze | forever, append only | replay any day |
| Silver | per compliance (e.g. 3 years); delete personal data on request (GDPR) | trusted history |
| Gold | current version (+ Delta history) | can always be rebuilt from silver |
| Delta file history | 7 days (VACUUM default) | time travel window |

---

## 9. Backfill (re-process history)

| Situation | What to do |
|---|---|
| One day was wrong in silver | rerun `02_silver_transform` with `ingestion_date = that day` |
| Silver logic changed for all history | drop the silver tables, rerun `02` for every ingestion date (oldest first), then `03` |
| Bronze must be reloaded from files | drop the bronze tables **and** delete `/Volumes/workspace/landing/checkpoints/bronze_<table>`, rerun `01` |
| Gold logic changed | just rerun `03` (gold is always rebuilt) |

**Never delete a bronze checkpoint without dropping its bronze table** (→ duplicates), and never drop a bronze
table without deleting its checkpoint (→ files skipped, table stays empty).

---

## 10. Checks between layers (`99_checks`)

```sql
-- Files vs bronze: every uploaded row arrived once
SELECT COUNT(*) FROM read_files('/Volumes/workspace/landing/raw/orders', format => 'json');
SELECT COUNT(*) FROM workspace.bronze.orders;

-- Bronze vs silver: bronze rows = silver rows + duplicates removed + quarantined rows
SELECT
  (SELECT COUNT(DISTINCT order_id) FROM workspace.bronze.orders)       AS distinct_orders_in_bronze,
  (SELECT COUNT(*) FROM workspace.silver.orders)                       AS silver_rows,
  (SELECT COUNT(DISTINCT order_id) FROM workspace.silver.orders_quarantine) AS quarantined_orders;
```
