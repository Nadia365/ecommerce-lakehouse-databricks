# Databricks notebook source
# DBTITLE 1,04 — Delta features: header
# MAGIC %md
# MAGIC # 04 — Delta features & maintenance (runbook)
# MAGIC
# MAGIC Not part of the daily flow. The Delta features behind the design (history, time
# MAGIC travel, RESTORE) and the weekly maintenance (clustering, OPTIMIZE, VACUUM).
# MAGIC
# MAGIC **Why:**
# MAGIC * Delta = ACID: MERGE works, reruns are safe, history/time travel are free
# MAGIC * liquid clustering replaces `partitionBy(year, month, day)` — no tiny date folders
# MAGIC * OPTIMIZE compacts small files → fast queries; VACUUM cleans old versions (7-day window)
# MAGIC * RESTORE is commented out on purpose — it changes data
# MAGIC
# MAGIC * **Input:** the bronze/silver/gold tables
# MAGIC * **Steps:** 1) CONFIG  2) history + time travel  3) RESTORE runbook
# MAGIC   4) cluster + OPTIMIZE (weekly)  5) VACUUM (weekly)

# COMMAND ----------

# DBTITLE 1,CONFIG: tables to maintain
# ============================================================================
# INPUT : nothing
# OUTPUT: tables to maintain (bronze excluded — stays untouched for audit)
# ============================================================================
# CATALOG: the Unity Catalog everything lives in (so every table below is
# built as f"{CATALOG}.silver.orders" etc. — one variable to change if the
# project ever moves to another catalog).
CATALOG = "workspace"

# MAINTAIN: the tables the weekly maintenance cells (OPTIMIZE / VACUUM) will
# loop over. bronze is deliberately NOT in this list — bronze is the raw,
# untouched audit copy, so we never re-cluster or aggressively vacuum it.
MAINTAIN = [
    f"{CATALOG}.silver.orders", f"{CATALOG}.silver.customers", f"{CATALOG}.silver.products",
    f"{CATALOG}.gold.daily_sales", f"{CATALOG}.gold.product_performance", f"{CATALOG}.gold.customer_360",
]

# DEMO_TABLE: the table used to DEMONSTRATE the Delta features in cells 3-4
# (history, time travel, RESTORE). Any Delta table would work — silver.orders
# is just a convenient, well-known example.
DEMO_TABLE = f"{CATALOG}.silver.orders"
print("maintaining:", MAINTAIN)

# COMMAND ----------

# DBTITLE 1,History + time travel
# ============================================================================
# INPUT : silver.orders (any Delta table works)
# OUTPUT: full change history + row count of the oldest version vs now
# ============================================================================
# DESCRIBE HISTORY: lists EVERY version (commit) Delta ever wrote to this table.
# Every MERGE / OPTIMIZE / RESTORE from the earlier notebooks = one row here,
# with its version number, operation type, timestamp and the files it touched.
# This is Delta's built-in audit log — no extra tooling needed.
display(spark.sql(f"DESCRIBE HISTORY {DEMO_TABLE}"))

# Find the OLDEST version number: aggregate MIN(version) over the history rows.
# .agg(...).first()[0] is the "1-row aggregate -> plain Python value" pattern
# (the aggregate returns a 1-row DataFrame, .first() pulls that Row to the
# driver, [0] takes the first column's value).
first_version = spark.sql(f"DESCRIBE HISTORY {DEMO_TABLE}").agg("MIN(version)").first()[0]

# TIME TRAVEL: "VERSION AS OF <n>" reads the table AS IT WAS at that version.
# Delta never overwrites files — old versions stay in storage — so this query
# is free and changes nothing. It's like SELECT ... from a backup, instantly.
old_count = spark.sql(
    f"SELECT COUNT(*) AS n FROM {DEMO_TABLE} VERSION AS OF {first_version}"
).first()["n"]

# The same table WITHOUT a version clause = the current (latest) version.
new_count = spark.sql(f"SELECT COUNT(*) AS n FROM {DEMO_TABLE}").first()["n"]
print(f"rows at version {first_version}: {old_count}  ->  now: {new_count}")

# COMMAND ----------

# DBTITLE 1,Runbook: RESTORE (commented on purpose)
# ============================================================================
# RUNBOOK — RESTORE changes data. Pick a version from the history above,
# un-comment ONE line, run it, then re-run the history cell to confirm.
# ============================================================================
# RESTORE rolls the WHOLE table back to an earlier version — like "git revert"
# for data. It is commented out ON PURPOSE:
#   1) it CHANGES the table (creates a new version that undoes everything after
#      the target) — it must never run by accident in a weekly job
#   2) restoring silver.orders to an older day would undo the MERGEs notebook 02
#      already landed for later run_dates
# When you actually need it (bad load, wrong run_date, accidental delete):
#   - pick a version number from the DESCRIBE HISTORY output above
#   - un-comment ONE line, run it
#   - re-run the history cell to confirm the table now shows a "RESTORE" version
# TO VERSION AS OF 1      -> go back to a specific version number
# TO TIMESTAMP AS OF '...'-> go back to whatever the table looked like at that moment
# spark.sql(f"RESTORE TABLE {DEMO_TABLE} TO VERSION AS OF 1")
# spark.sql(f"RESTORE TABLE {DEMO_TABLE} TO TIMESTAMP AS OF '2026-12-11T07:00:00Z'")
print("Runbook only — nothing executed. Un-comment a line when you need it.")

# COMMAND ----------

# DBTITLE 1,Cluster + OPTIMIZE (weekly)
# ============================================================================
# INPUT : MAINTAIN tables
# OUTPUT: orders clustered by order_date; all tables compacted
# Safe to run weekly.
# ============================================================================
# LIQUID CLUSTERING: physically reorganizes silver.orders by order_date so that
# queries filtering on a date can skip most of the data (like partitioning, but
# smarter: it was chosen instead of partitionBy(year, month, day) because a
# partition-per-day scheme would create thousands of tiny folders for one
# day-sized table). Run ONCE — afterwards, every MERGE + OPTIMIZE keeps the
# clustering updated automatically; no need to re-issue this ALTER.
spark.sql(f"ALTER TABLE {CATALOG}.silver.orders CLUSTER BY (order_date)")
print("OK clustered silver.orders by order_date")

# OPTIMIZE: compacts the many small files left behind by a week of incremental
# MERGE runs into a few large ones. Many small files = slow queries (Spark has
# to open and list each one); a few big files = fast. On liquid-clustered tables
# it also re-clusters the newly written data. Idempotent — re-running when
# nothing changed is cheap, so it's safe in the weekly loop.
for table in MAINTAIN:
    spark.sql(f"OPTIMIZE {table}")
    print("OK  OPTIMIZE", table)

# COMMAND ----------

# DBTITLE 1,VACUUM (weekly)
# ============================================================================
# INPUT : MAINTAIN tables
# OUTPUT: file versions older than 7 days deleted (storage reclaimed)
# ============================================================================
# VACUUM: physically deletes the old file versions that time travel and RESTORE
# depend on. Delta's default retention is 7 days (168h); calling VACUUM with no
# argument removes everything older than that, shrinking storage back toward
# the size of the current data (a week of MERGEs otherwise stacks up old
# versions of every changed file).
#
# Why it runs LAST, and why the 7-day window matters:
#   - run it AFTER OPTIMIZE, so the freshly compacted versions are the survivors
#   - never vacuum right after a bad load — the 7-day window is exactly what
#     keeps RESTORE (cell above) possible; vacuuming removes that safety net
#   - bronze is not vacuumed (not in MAINTAIN) — it stays untouched for audit
for table in MAINTAIN:
    spark.sql(f"VACUUM {table}")
    print("OK  VACUUM", table)