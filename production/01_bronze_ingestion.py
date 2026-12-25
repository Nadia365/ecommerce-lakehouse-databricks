# Databricks notebook source
# DBTITLE 1,01 — Bronze ingestion: header
# MAGIC %md
# MAGIC # 01 — Bronze ingestion
# MAGIC
# MAGIC ## What this notebook does (in plain words)
# MAGIC
# MAGIC Somewhere outside Databricks, JSON files arrive for three tables: **orders**, **customers** and **products**.
# MAGIC Those files are sitting in a Unity Catalog **volume** — think of it as a cloud folder that Databricks governs:
# MAGIC
# MAGIC ```
# MAGIC /Volumes/workspace/landing/raw/
# MAGIC     ├── orders/       ← JSON files for orders, one folder per day (ingestion_date=YYYY-MM-DD)
# MAGIC     ├── customers/    ← JSON files for customers
# MAGIC     └── products/     ← JSON files for products
# MAGIC ```
# MAGIC
# MAGIC This notebook copies every **new** file from those folders into the corresponding **bronze table**
# MAGIC (`workspace.bronze.orders`, `workspace.bronze.customers`, `workspace.bronze.products`),
# MAGIC without changing the data — bronze keeps the rows exactly as they arrived.
# MAGIC
# MAGIC ## How it does it — cell by cell
# MAGIC
# MAGIC | Cell | What it does |
# MAGIC | --- | --- |
# MAGIC | 2 — CONFIG | Sets the paths (volume, checkpoints) and the list of tables to load |
# MAGIC | 3 — Function | `ingest_to_bronze(table)`: reads new JSON files for ONE table with Auto Loader, adds lineage columns, appends them to its bronze table, then stops |
# MAGIC | 4 — Run loop | Calls that function once per table: orders, then customers, then products. If any table fails, the whole cell fails loudly |
# MAGIC | 5 — Audit | Shows how many rows came from each file/day, and checks that no data was "rescued" (i.e. didn't fit the schema) |
# MAGIC
# MAGIC ## Why it's built this way
# MAGIC
# MAGIC * **One ingestion per table:** Auto Loader watches one folder and writes one table at a time, so the function runs once per table — that's the loop in cell 4.
# MAGIC * **Only new files are loaded:** Auto Loader remembers (in a **checkpoint** folder) which files it already read. Re-running the notebook is always safe — nothing is loaded twice.
# MAGIC * **Run and stop:** `trigger(availableNow=True)` means "load whatever new files exist right now, then stop" — a daily incremental batch, not a stream that runs forever.
# MAGIC * **Bronze = raw backup:** rows are appended exactly as they arrived, plus 3 extra columns recording where each row came from (`_source_file`), which day's folder it was in (`_ingestion_date`), and when it was loaded (`_ingested_at`).
# MAGIC * **mergeSchema:** if a future file contains a new column, the load won't break — the column is just added.

# COMMAND ----------

# DBTITLE 1,CONFIG — paths and JSON options
# ============================================================================
# INPUT : nothing
# OUTPUT: paths + options used below
# ============================================================================
import pyspark.sql.functions as F   # Spark SQL functions shorthand

CATALOG = "workspace"
SCHEMA_BRONZE = "bronze"
VOLUME_RAW         = f"/Volumes/{CATALOG}/landing/raw"         # JSON files
VOLUME_CHECKPOINTS = f"/Volumes/{CATALOG}/landing/checkpoints" # Auto Loader memory
TABLES = ["orders", "customers", "products"]

# JSON files come in two shapes — `multiLine` tells Spark which one to expect:
#   "true"  = JSON ARRAY: the whole file is one [...] array, objects can span many
#             lines. Open a file: starts with "[" → use "true"
#   "false" = JSON LINES: one complete object per line, no wrapping [ ].
#             Every line starts with "{" → use "false" (the default)
# WRONG value = rows silently missing (usually NO error) — always check one file first
MULTILINE = "true"

print("tables:", TABLES, "| multiline:", MULTILINE)

# COMMAND ----------

# DBTITLE 1,Function: ingest_to_bronze(table)
# ============================================================================
# INPUT : table name (e.g. "orders")
# OUTPUT: appends NEW rows to bronze.<table>; returns rows loaded this run
# STEPS : 1) Auto Loader reads the table's folder (new files only)
#         2) add lineage columns  3) append to bronze, then stop
# ============================================================================
def ingest_to_bronze(table: str) -> int:
    # NOTE: `table` is just a NAME (e.g. "orders"), NOT a table of data.
    # That one name derives 3 paths that share the same convention:
    #   source folder   /Volumes/.../raw/<table>         <- the real input (JSON files)
    #   target table    workspace.bronze.<table>        <- where rows are appended
    #   checkpoint dir  .../checkpoints/bronze_<table>   <- Auto Loader's memory of done files
    df = (            # streaming DataFrame = a lazy PLAN, no data read yet
        spark.readStream.format("cloudFiles")          # Auto Loader
        .option("cloudFiles.format", "json")           # files are JSON
        .option("multiLine", MULTILINE)                # array vs JSON lines
        .option("cloudFiles.inferColumnTypes", "true")   # numbers as numbers
        .option("cloudFiles.schemaLocation", f"{VOLUME_CHECKPOINTS}/bronze_{table}")
        .load(f"{VOLUME_RAW}/{table}")  # watch this folder
        # _metadata = HIDDEN column the file reader fills in for FREE, per row,
        # while it opens each file: file_path, file_name, file_size,
        # file_modification_time... It comes from the reader, not from the JSON.
        .withColumn("_source_file", F.col("_metadata.file_path"))              # which file this row came from
        .withColumn("_ingestion_date",             # which date folder
                    F.regexp_extract(F.col("_metadata.file_path"),
                                     r"ingestion_date=(\d{4}-\d{2}-\d{2})", 1).cast("date"))
        .withColumn("_ingested_at", F.current_timestamp())              
        # when loaded
    )
    # Nothing above has read any files yet — the plan only RUNS when the stream starts:
    query = (
        df.writeStream
        .option("checkpointLocation", f"{VOLUME_CHECKPOINTS}/bronze_{table}")  # files already done
        .option("mergeSchema", "true")                                    # allow new columns
        .trigger(availableNow=True)                                       # new files, then STOP
        .toTable(f"{CATALOG}.{SCHEMA_BRONZE}.{table}")
    )
    query.awaitTermination()
    # lastProgress may be None or lack numInputRows (e.g. run with no new files) —
    # guard both, otherwise int(None) crashes AFTER the data was already written
    progress = query.lastProgress or {}
    return int(progress.get("numInputRows") or 0)

# COMMAND ----------

# DBTITLE 1,Run ingestion for all tables
# ============================================================================
# INPUT : the function above + JSON files in the volume
# OUTPUT: bronze rows appended; FAILS if any table fails
# ============================================================================
results, failures = {}, []

for table in TABLES:
    try:
        results[table] = ingest_to_bronze(table)
        print(f"OK  {table}: {results[table]} new rows")
    except Exception as e:
        failures.append(table)
        print(f"FAIL {table}: {e}")

print("\n===== BRONZE SUMMARY =====", results)
if failures:
    raise RuntimeError(f"bronze ingestion failed for: {failures}")

# COMMAND ----------

# DBTITLE 1,Audit: rows per file, rescued data
# ============================================================================
# INPUT : bronze tables just loaded
# OUTPUT: rows per file/day + rescued-row count (should be 0)
# ============================================================================
display(
    spark.sql(f"""
        SELECT _ingestion_date, _source_file, COUNT(*) AS rows
        FROM {CATALOG}.{SCHEMA_BRONZE}.orders
        GROUP BY _ingestion_date, _source_file
        ORDER BY _ingestion_date
    """)
)

rescued = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {CATALOG}.{SCHEMA_BRONZE}.orders
    WHERE _rescued_data IS NOT NULL
""").first()["n"]
print(f"rescued rows (didn't fit the schema): {rescued}")