# Databricks notebook source
# DBTITLE 1,02 — Silver transform: header
# MAGIC %md
# MAGIC # 02 — Silver transform (bronze → silver)
# MAGIC
# MAGIC ## What this notebook does (in plain words)
# MAGIC
# MAGIC Notebook 01 (bronze) already copied the raw JSON files, unchanged, into
# MAGIC `workspace.bronze.orders / customers / products` — every row still exactly as it arrived, everything
# MAGIC as strings, with 3 lineage columns saying which file, which day's folder, and when it was loaded.
# MAGIC
# MAGIC This notebook is the **cleaning stage** — one ingestion date at a time, per table. Concretely,
# MAGIC take `orders` for date 2026-12-05:
# MAGIC
# MAGIC 1. **Read that day only** — rows from `workspace.bronze.orders` where `_ingestion_date = 2026-12-05`
# MAGIC 2. **Strings → real types** — bronze landed everything as text, so `"2026-12-05"` becomes a DATE,
# MAGIC    `"3"` an INT, `"19.99"` a DECIMAL(10,2). A value that doesn't fit its type (e.g. `"abc"` as a
# MAGIC    quantity) becomes NULL instead of crashing
# MAGIC 3. **Dedup on the business key** — `order_id` for orders, `customer_id` for customers,
# MAGIC    `product_id` for products. If the SAME key landed twice (file re-sent / rerun of 01), keep only
# MAGIC    the row with the latest `_ingested_at` and drop the older copies
# MAGIC 4. **Validate each row** against that table's rules from the SPECS dict (cell 3):
# MAGIC    * orders — order_id, customer_id, order_date, status NOT NULL; subtotal >= 0; total_amount >= 0
# MAGIC    * customers — customer_id, first_name, registration_date NOT NULL; email LIKE '%@%'
# MAGIC    * products — product_id, product_name, category_id NOT NULL; price >= 0
# MAGIC 5. **Split** — rows passing ALL rules → silver; rows failing ANY rule (including NULL left over
# MAGIC    from a bad cast) → `<table>_quarantine`, stored not dropped
# MAGIC
# MAGIC Unlike notebook 01 (which streams new **files**), this notebook does NOT stream: it does a plain
# MAGIC batch read of the bronze tables, filtered to one day. Rerunning the same day is always safe —
# MAGIC rows are replaced, never duplicated.
# MAGIC
# MAGIC **MERGE is NOT the validation.** Validation happens in step 4 — cell 4 builds one TRUE/FALSE per
# MAGIC row from the SPECS rules and splits valid/invalid. MERGE (cell 5) is only the *write*: it puts the
# MAGIC ALREADY-cleaned rows into silver without duplicating on rerun (key exists → UPDATE, key new →
# MAGIC INSERT). Expectations (`@dlt.expect(...)` / `expect_all`) are the equivalent feature in Spark
# MAGIC Declarative Pipelines: there, you write the rules as expectations and the pipeline itself drops or
# MAGIC quarantines bad rows. In a plain notebook, expectations don't exist — so SPECS + valid/invalid
# MAGIC split + a quarantine table reproduces the same idea by hand.
# MAGIC
# MAGIC ## How it does it — cell by cell
# MAGIC
# MAGIC | Cell | What it does |
# MAGIC | --- | --- |
# MAGIC | 2 — Widget | Picks the day to process: empty widget = latest date in bronze (daily job), a typed date = backfill that day |
# MAGIC | 3 — SPECS | THE config: per table — business key, column casts, validation rules. Edit rules here, not in the code |
# MAGIC | 4 — Function | `clean_dedup_validate(table)`: read that day's bronze rows → cast to spec types (bad value → NULL) → keep newest row per key → split valid / invalid |
# MAGIC | 5 — Function | `merge_and_quarantine(table, ...)`: MERGE valid rows into silver on the key (exists → UPDATE, new → INSERT); invalid rows go to `<table>_quarantine`, rerun-safe |
# MAGIC | 6 — Run loop | Runs the two functions for every table in SPECS. Any failure fails the whole cell |
# MAGIC | 7 — Checks | Fails loudly if a business key appears twice in silver; reports how many rows were quarantined |
# MAGIC
# MAGIC ## Why it's built this way
# MAGIC
# MAGIC * **One date at a time:** files land in bronze grouped by day (`ingestion_date=YYYY-MM-DD`
# MAGIC   folders), so the daily job cleans only the latest day's slice — small work, targeted reruns,
# MAGIC   and a backfill is just typing a date in the widget. No full bronze rescan ever.
# MAGIC * **How bronze and silver are connected:** by a plain table read + `_ingestion_date` filter,
# MAGIC   nothing else. Notebook 01's streaming STOPS the moment rows land in bronze; silver picks them
# MAGIC   up in a batch. Silver *could* stream (`readStream` + `foreachBatch` + MERGE — that is what
# MAGIC   Auto CDC does in Spark Declarative Pipelines), but then backfilling or re-cleaning one
# MAGIC   specific day gets much harder. Batch keeps the "fix any day, any time" freedom.
# MAGIC * **MERGE on the business key = idempotent:** rerunning a day replaces rows instead of appending them a second time (the original `append` duplicated on rerun)
# MAGIC * **Newest row per key wins:** `row_number()` ordered by `_ingested_at` keeps the latest version of each key, not an arbitrary one
# MAGIC * **Rules in one place:** validation lives in the SPECS dict — change a rule, don't touch the code
# MAGIC * **NULL = invalid:** a bad cast turns a value NULL, the validation AND returns NULL, and `coalesce` forces it to FALSE — so broken rows go to quarantine, never pass by accident
# MAGIC * **Bad rows are quarantined, not dropped:** one quarantine table per source, so you can inspect and reprocess failures later
# MAGIC
# MAGIC * **Input:** bronze rows for one date
# MAGIC * **Output:** `silver.orders | customers | products` + `<table>_quarantine`
# MAGIC
# MAGIC > Order items are a SEPARATE file (`ecommerce_order_items.json`, key `order_item_id`) — add it as a
# MAGIC > fourth table in bronze + SPECS if the use case needs line-level data.

# COMMAND ----------

# DBTITLE 1,Widget: ingestion date
# ============================================================================
# INPUT : widget value (or bronze, to find the latest date)
# OUTPUT: run_date ("YYYY-MM-DD") used by every cell below
# ============================================================================
import pyspark.sql.functions as F
from pyspark.sql import Window

CATALOG = "workspace"   # the Unity Catalog catalog that holds the bronze/ and silver/ schemas

# A widget is just a text box Databricks shows above the notebook.
#   Daily job  -> leave it EMPTY: we take the LATEST date present in bronze (max of _ingestion_date)
#   Backfill   -> type a date like "2026-12-05": only that day's bronze rows get reprocessed
dbutils.widgets.text("ingestion_date", "")        # create the text box above the notebook (default = empty string)
run_date = dbutils.widgets.get("ingestion_date")     # read what is in it -> "" if nothing was typed, never None

if run_date == "":                               # empty = latest date in bronze
    # Ask bronze.orders: "what is the newest day you have rows for?"
    #   spark.table(...)                -> the whole bronze orders table (lazy: nothing runs yet)
    #   .agg(F.max("_ingestion_date"))  -> ONE row holding the LARGEST date in that column
    #   .first()[0]                     -> execute it, take that row's first column
    #   result: a datetime.date object — or None if bronze has zero rows
    latest = spark.table(f"{CATALOG}.bronze.orders").agg(F.max("_ingestion_date")).first()[0]
    # assert = a guard: if the condition is FALSE, the notebook STOPS right
    # here with the message given below. If bronze is empty, "latest" is
    # None, so no date can be picked — better to fail NOW with a clear
    # reason ("run 01 first") than to crash later in a confusing way or
    # silently process nothing. If the condition is TRUE, nothing happens
    # and the code just continues to the next line.
    assert latest is not None, "bronze.orders is empty — run 01 first"
    run_date = latest.isoformat()   # datetime.date -> "YYYY-MM-DD" text, the exact same format as typing a date in the widget

print("Processing ingestion_date =", run_date)

# --- REMARK: what "backfill" means in DE, and the Databricks practice ----
# In general data engineering, a BACKFILL = reprocessing PAST data, either
# because it was never loaded (failed job, new source) or because the logic
# changed and history must be re-applied. It is NOT a special background job
# by definition — that is just one way to RUN it.
#
# Databricks practice for a per-day pipeline like this one: a "date-
# parameterized rerun". The SAME job runs once per historical date with the
# date parameter set — manually via this widget, or automated by triggering
# job runs with different parameters (Jobs UI / API loop). No new code is
# written for the backfill; backfilling = N runs of the daily job.
#
# This only works because every run is IDEMPOTENT (rerun-safe):
#   - MERGE replaces rows instead of appending -> no duplicates on rerun
#   - quarantine is delete-then-append for the date -> no stacking
# For very large history (months at once), teams instead do a one-off FULL
# RELOAD: a temporary job that reads ALL bronze (no date filter) and rewrites
# silver in one pass, because looping hundreds of daily runs would be slow
# and pay many cluster startups.

# COMMAND ----------

# DBTITLE 1,CONFIG: table specs
# ============================================================================
# INPUT : nothing — this IS the config: key, casts, validation rules per table
# ============================================================================
SPECS = {
    # columns match the REAL e-commerce JSON files (ecommerce_orders/customers/products.json)
    "orders": {
        "key": "order_id",                     # one silver row per order_id
        "casts": {"order_id": "string", "order_number": "string", "customer_id": "string",
                  "order_date": "date", "status": "string",
                  "subtotal": "decimal(10,2)", "discount_percent": "int",
                  "shipping_cost": "decimal(10,2)", "tax_amount": "decimal(10,2)",
                  "total_amount": "decimal(12,2)",
                  "payment_method": "string", "shipping_method": "string",
                  "promotion_id": "string"},
        "valid": ["order_id IS NOT NULL", "customer_id IS NOT NULL",
                  "order_date IS NOT NULL", "status IS NOT NULL",
                  "subtotal >= 0", "total_amount >= 0"],
    },
    "customers": {
        "key": "customer_id",
        "casts": {"customer_id": "string", "first_name": "string", "last_name": "string",
                  "email": "string", "phone": "string", "birth_date": "date",
                  "city": "string", "country": "string", "postal_code": "string",
                  "segment": "string", "registration_date": "date",
                  "last_login": "date", "is_verified": "boolean",
                  "accepts_marketing": "boolean"},
        "valid": ["customer_id IS NOT NULL", "first_name IS NOT NULL",
                  "email LIKE '%@%'", "registration_date IS NOT NULL"],
    },
    "products": {
        "key": "product_id",
        "casts": {"product_id": "string", "sku": "string", "product_name": "string",
                  "category_id": "string", "brand_id": "string", "supplier_id": "string",
                  "price": "decimal(10,2)", "cost": "decimal(10,2)",
                  "weight_kg": "decimal(8,2)", "is_active": "boolean",
                  "created_at": "date", "updated_at": "date"},
        "valid": ["product_id IS NOT NULL", "product_name IS NOT NULL",
                  "category_id IS NOT NULL", "price >= 0"],
    },
}
print("specs loaded for:", list(SPECS))

# COMMAND ----------

# DBTITLE 1,Function: clean, dedup, validate
# ============================================================================
# INPUT : table name + SPECS + run_date
# OUTPUT: (valid, invalid) DataFrames
# STEPS : 1) read this date's bronze rows  2) cast to spec types
#         3) dedup (keep newest per key)  4) split valid / invalid
# ============================================================================
def clean_dedup_validate(table: str):
    spec, key = SPECS[table], SPECS[table]["key"]

    # BATCH read from the bronze TABLE — this notebook does NOT stream.
    # It takes only the rows that landed for run_date; rerunning the same day reads the same rows.
    bronze = spark.table(f"{CATALOG}.bronze.{table}").filter(F.col("_ingestion_date") == run_date)

    typed = bronze                                            # start from the raw bronze rows
    for col_name, col_type in spec["casts"].items():
        typed = typed.withColumn(col_name, F.col(col_name).cast(col_type))  # bad value -> NULL
    # (bronze was schema-on-read: everything landed as strings — this is where numbers/dates are born)
    typed = typed.drop("_rescued_data")

    # dedup: if the same key arrived several times (file re-sent, rerun), keep only the NEWEST.
    # row_number() numbers rows 1,2,3... inside each key group, newest _ingested_at first;
    # rn = 1 = the newest version of that key — all older copies are dropped.
    w = Window.partitionBy(key).orderBy(F.col("_ingested_at").desc())
    dedup = typed.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    # validation: the SPECS rules are joined with AND → one TRUE/FALSE per row.
    # If a rule hits NULL (e.g. a bad cast made quantity NULL), AND returns NULL,
    # and coalesce turns that NULL into FALSE — a NULL row is treated as INVALID,
    # never valid-by-accident. Invalid rows are NOT dropped: they go to quarantine.
    is_valid = F.coalesce(F.expr(" AND ".join(spec["valid"])), F.lit(False))
    valid   = dedup.filter(is_valid)                                                    # -> silver
    invalid = dedup.filter(~is_valid).withColumn("_quarantined_at", F.current_timestamp())  # -> quarantine

    print(f"{table}: bronze={bronze.count()} dedup={dedup.count()} "
          f"valid={valid.count()} invalid={invalid.count()}")
    return valid, invalid

# COMMAND ----------

# DBTITLE 1,Function: MERGE + quarantine
# ============================================================================
# INPUT : (valid, invalid) from the cell above
# OUTPUT: silver.<table> MERGEd + <table>_quarantine replaced for this date
# STEPS : 1) create the table empty on first run  2) MERGE (update or insert)
#         3) quarantine: replace this date's rows (rerun-safe)
# ============================================================================
def merge_and_quarantine(table: str, valid, invalid) -> None:
    key    = SPECS[table]["key"]
    silver = f"{CATALOG}.silver.{table}"

    if not spark.catalog.tableExists(silver):
        valid.limit(0).write.saveAsTable(silver)          # first run: create the table with 0 rows (schema only)

    valid.createOrReplaceTempView("rows_to_merge")
    # MERGE = "upsert": compare silver (t = target) with the cleaned rows (s = source) on the key:
    #   key already in silver -> UPDATE that row (replace with the new version)
    #   key not yet in silver -> INSERT it
    # This is what makes rerunning a day SAFE: rows are replaced, never duplicated
    # (a plain append would add the same day's rows a second time).
    # SCHEMA EVOLUTION: if the source has a new column, silver's schema grows automatically.
    spark.sql(f"""
        MERGE WITH SCHEMA EVOLUTION INTO {silver} AS t
        USING rows_to_merge AS s
        ON t.{key} = s.{key}
        WHEN MATCHED THEN UPDATE SET *      -- exists -> replace
        WHEN NOT MATCHED THEN INSERT *      -- new    -> add
    """)

    # quarantine = the "bad rows" side table: rows that failed a rule are STORED,
    # never silently dropped, so you can inspect and reprocess them later.
    q = f"{CATALOG}.silver.{table}_quarantine"            # one quarantine per table
    if spark.catalog.tableExists(q):
        # rerun-safe: DELETE this date's old quarantined rows first, then append today's
        # (otherwise rerunning the same date would stack duplicate quarantine rows)
        spark.sql(f"DELETE FROM {q} WHERE _ingestion_date = '{run_date}'")
        invalid.write.mode("append").saveAsTable(q)
    else:
        invalid.write.saveAsTable(q)                      # first run: create with today's bad rows

# COMMAND ----------

# DBTITLE 1,Run silver for all tables
# ============================================================================
# INPUT : the two functions above
# OUTPUT: silver updated for run_date; FAILS if any table fails
# ============================================================================
failures = []
for table in SPECS:
    try:
        valid, invalid = clean_dedup_validate(table)
        merge_and_quarantine(table, valid, invalid)
        print(f"OK  {table} merged for {run_date}")
    except Exception as e:
        failures.append(table)
        print(f"FAIL {table}: {e}")

if failures:
    raise RuntimeError(f"silver failed for: {failures}")

# COMMAND ----------

# DBTITLE 1,Post-checks: unique keys, quarantine count
# ============================================================================
# INPUT : silver tables just merged
# OUTPUT: FAILS if any business key appears twice in silver
# ============================================================================
for table, spec in SPECS.items():
    key = spec["key"]
    dups = spark.sql(f"""
        SELECT {key}, COUNT(*) AS n FROM {CATALOG}.silver.{table}
        GROUP BY {key} HAVING COUNT(*) > 1
    """).count()
    assert dups == 0, f"{table}: {dups} duplicate keys in silver!"
    print(f"OK  {table}: no duplicate {key}")

rejected = spark.sql(f"""
    SELECT COUNT(*) AS n FROM {CATALOG}.silver.orders_quarantine
    WHERE _ingestion_date = '{run_date}'
""").first()["n"]
print(f"info: {rejected} rows quarantined for {run_date}")