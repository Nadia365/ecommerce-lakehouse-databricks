# Databricks notebook source
# DBTITLE 1,99 — Checks: header
# MAGIC %md
# MAGIC # 99 — Checks: reconcile every layer
# MAGIC
# MAGIC Read-only. Verifies nothing was lost or duplicated between layers:
# MAGIC files vs bronze, bronze vs silver (+ quarantine), silver vs gold.
# MAGIC A failed check fails the run — prints alone are never read.
# MAGIC
# MAGIC * **Input:** landing files + bronze/silver/gold tables
# MAGIC * **Output:** PASS/FAIL report; raises on any broken invariant
# MAGIC * **Steps:** 1) CONFIG  2) files vs bronze  3) bronze vs silver  4) silver vs gold  5) summary

# COMMAND ----------

# DBTITLE 1,CONFIG + check helper
# ============================================================================
# INPUT : nothing
# OUTPUT: names + the check() helper used by all cells below
# ============================================================================
# CATALOG: the Unity Catalog the bronze/silver/gold tables live in
# (same variable as in notebooks 01-03).
CATALOG = "workspace"

# VOLUME_RAW: the landing volume — the ORIGINAL JSON files, exactly as
# uploaded. Check 1 (cell below) re-reads these files directly and compares
# them to bronze, so nothing can be lost between upload and bronze unnoticed.
VOLUME_RAW = f"/Volumes/{CATALOG}/landing/raw"

# KEYS: table -> business key. The reconciliation checks count DISTINCT keys
# (not raw rows), so each table must know which column identifies one entity.
KEYS = {"orders": "order_id", "customers": "customer_id", "products": "product_id"}

# RESULTS: collects the outcome of every check in this notebook. Prints alone
# are never read — the LAST cell uses this list to decide whether the whole
# run must FAIL. That is the point of this notebook: checks must ENFORCE,
# not just inform.
RESULTS = []

def check(name, passed, detail):
    # Record one check outcome:
    #   name   -> human-readable label, e.g. "files vs bronze [orders]"
    #   passed -> the boolean result of the comparison (computed BEFORE this call)
    #   detail -> the numbers that were compared, so a FAIL is self-explanatory
    # {'PASS' if passed else 'FAIL'} is an inline conditional: PASS when
    # passed is True, FAIL when False.
    print(f"[{'PASS' if passed else 'FAIL'}] {name}  {detail}")
    RESULTS.append((name, passed, detail))

# COMMAND ----------

# DBTITLE 1,Check 1: files vs bronze
# ============================================================================
# INPUT : landing files + bronze tables
# OUTPUT: PASS if every uploaded row arrived in bronze
# ============================================================================
# CHECK 1 — "nothing lost at ingestion": count the rows in the RAW landing
# files, then count bronze. Bronze never filters anything (it is the raw
# audit copy and keeps duplicates too), so the two numbers must match
# exactly. If they don't, notebook 01 dropped data.
for table in KEYS:                          # orders, customers, products
    # read_files(...): reads the raw JSON files STRAIGHT from the landing
    # volume — bypassing the bronze table entirely. This is an independent
    # source of truth: don't trust the table, trust the files it came from.
    # .first()["n"] = the "1-row aggregate -> plain value" pattern
    # (aggregate -> 1-row DataFrame -> .first() pulls the Row -> ["n"] the column).
    files_rows = spark.sql(
        f"SELECT COUNT(*) AS n FROM read_files('{VOLUME_RAW}/{table}', format => 'json')"
    ).first()["n"]

    # Same count from the bronze table itself.
    bronze_rows = spark.table(f"{CATALOG}.bronze.{table}").count()

    # The invariant: row-for-row equality between files and bronze.
    check(f"files vs bronze [{table}]", files_rows == bronze_rows,
          f"files={files_rows} bronze={bronze_rows}")

# COMMAND ----------

# DBTITLE 1,Check 2: bronze vs silver
# ============================================================================
# INPUT : bronze + silver + quarantine tables
# OUTPUT: PASS if silver rows + quarantined keys == distinct keys in bronze
# ============================================================================
# CHECK 2 — "nothing lost in the silver transform": every business key that
# entered the silver step must have ended up in exactly ONE of two places:
#   (a) the silver table itself, or
#   (b) the quarantine table (rows that failed a validity rule in notebook 02).
# So: silver rows + quarantined keys must equal the DISTINCT keys in bronze.
# COUNT(DISTINCT key) on bronze because bronze can hold the same key more
# than once across ingestion days — silver deduplicates on the business key,
# bronze deliberately does not.
for table, key in KEYS.items():      # (table name, business key) pairs
    bronze_keys = spark.sql(
        f"SELECT COUNT(DISTINCT {key}) AS n FROM {CATALOG}.bronze.{table}"
    ).first()["n"]
    silver_rows = spark.table(f"{CATALOG}.silver.{table}").count()

    # The quarantine table only exists once notebook 02 actually quarantined
    # rows for this entity. tableExists() guards against querying a table that
    # was never created — "no bad rows yet" simply counts as 0 quarantined.
    q_table = f"{CATALOG}.silver.{table}_quarantine"
    q_keys = (spark.sql(f"SELECT COUNT(DISTINCT {key}) AS n FROM {q_table}").first()["n"]
              if spark.catalog.tableExists(q_table) else 0)

    # The invariant: silver + quarantine == every key bronze had. A FAIL here
    # means rows either vanished during the transform, or silver's dedup on
    # the business key is not working.
    check(f"bronze vs silver [{table}]",
          silver_rows + q_keys == bronze_keys,
          f"bronze keys={bronze_keys} silver={silver_rows} quarantine={q_keys}")

# COMMAND ----------

# DBTITLE 1,Check 3: silver vs gold
# ============================================================================
# INPUT : silver + gold tables
# OUTPUT: PASS if gold revenue == silver revenue and no duplicate rows
# ============================================================================
# CHECK 3a — "gold didn't change the numbers": gold is only silver, re-shaped.
# So recompute the headline metric (revenue) DIRECTLY from silver, then read
# the pre-aggregated value from gold.daily_sales, and demand they match.
# Recomputing from the source is the point — it catches any bug in
# notebook 03's joins, filters or group-bys.
silver_rev = spark.sql(f"""
    SELECT COALESCE(SUM(o.total), 0) AS rev
    FROM {CATALOG}.silver.orders o
    JOIN {CATALOG}.silver.products p ON o.product_id = p.product_id
""").first()["rev"]
# COALESCE(SUM(...), 0): SUM over an EMPTY table returns NULL, not 0 —
# COALESCE swaps that NULL for 0 so an empty pipeline compares against an
# empty gold table as 0 == 0 instead of crashing on NULL.
gold_rev = spark.sql(
    f"SELECT COALESCE(SUM(revenue), 0) AS rev FROM {CATALOG}.gold.daily_sales"
).first()["rev"]
check("silver vs gold [revenue]", gold_rev == silver_rev,
      f"silver={silver_rev} gold={gold_rev}")

# CHECK 3b — "gold's grain is intact": daily_sales is supposed to hold
# exactly one row per (order_date, category). GROUP BY ... HAVING COUNT(*) > 1
# returns the groups that appear MORE than once — duplicated grain — and the
# check demands zero of them. (.count() directly: the number of duplicate
# groups is itself the answer; no .first() needed here.)
dups = spark.sql(f"""
    SELECT order_date, category FROM {CATALOG}.gold.daily_sales
    GROUP BY order_date, category HAVING COUNT(*) > 1
""").count()
check("gold.daily_sales [unique rows]", dups == 0, f"duplicate groups: {dups}")

# COMMAND ----------

# DBTITLE 1,Health summary + hard stop
# ============================================================================
# INPUT : RESULTS from the checks above
# OUTPUT: final report; FAILS the run if any check failed
# ============================================================================
# Final report: replay every recorded check in one compact list so the whole
# pipeline's health is visible at a glance after the run.
print("================ PIPELINE HEALTH ================")
for name, passed, detail in RESULTS:   # unpack the recorded (name, passed, detail) tuples
    print(f"  {'PASS' if passed else 'FAIL'}  {name}  {detail}")

# Collect the names of every FAILED check:
# [name for name, passed, _ in RESULTS if not passed] is a list comprehension
# that filters RESULTS down to the entries where passed is False; the _ is a
# throwaway variable for the detail we don't need here.
failed = [name for name, passed, _ in RESULTS if not passed]

# THE HARD STOP: raising an exception fails this notebook run — and the job
# running it, if it is scheduled. That is deliberate: this notebook's
# philosophy is "a failed check fails the run". Alerts then fire from the
# failed run, instead of a green-looking log with a FAIL buried in the middle.
if failed:
    raise RuntimeError(f"{len(failed)} check(s) failed: {failed}")
print("\nAll checks passed.")