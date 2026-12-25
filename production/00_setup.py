# Databricks notebook source
# DBTITLE 1,00 — Setup: header
# MAGIC %md
# MAGIC # 00 — Setup: create the lakehouse skeleton
# MAGIC
# MAGIC Run **once**. Creates schemas, volumes and folders. Safe to rerun (`IF NOT EXISTS`).
# MAGIC
# MAGIC **Why:** one schema per zone = permissions per audience. Raw files and checkpoints
# MAGIC in separate volumes, so resetting one can't delete the other.
# MAGIC
# MAGIC * **Input:** nothing (edit CONFIG only if your names differ)
# MAGIC * **Output:** 4 schemas, 2 volumes, one folder per table
# MAGIC * **Steps:** 1) CONFIG  2) schemas  3) volumes + folders  4) verify

# COMMAND ----------

# DBTITLE 1,CONFIG — names and paths
# ============================================================================
# INPUT : nothing (edit here if your environment differs)
# OUTPUT: all names used by this notebook (copy into the other notebooks)
# ============================================================================
CATALOG = "workspace"            # Unity Catalog catalog (default in Free Edition)

SCHEMA_LANDING = "landing"       # raw files + pipeline memory (volumes only)
SCHEMA_BRONZE  = "bronze"        # raw tables (append only)
SCHEMA_SILVER  = "silver"        # cleaned tables (+ quarantine)
SCHEMA_GOLD    = "gold"          # business models

VOLUME_RAW         = f"/Volumes/{CATALOG}/{SCHEMA_LANDING}/raw"          # JSON files land here
VOLUME_CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA_LANDING}/checkpoints" # Auto Loader memory

TABLES = ["orders", "customers", "products"]   # one folder per source table

print("raw        :", VOLUME_RAW)
print("checkpoints:", VOLUME_CHECKPOINTS)
print("tables     :", TABLES)

# COMMAND ----------

# DBTITLE 1,Create the 4 schemas
# ============================================================================
# INPUT : CONFIG above
# OUTPUT: the 4 zone schemas (rerun-safe: IF NOT EXISTS)
# ============================================================================
for schema in [SCHEMA_LANDING, SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    print("OK schema", f"{CATALOG}.{schema}")

# COMMAND ----------

# DBTITLE 1,Create volumes and folders
# ============================================================================
# INPUT : CONFIG above
# OUTPUT: volumes "raw" + "checkpoints", one folder per table
# ============================================================================
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_LANDING}.raw")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_LANDING}.checkpoints")

for table in TABLES:
    dbutils.fs.mkdirs(f"{VOLUME_RAW}/{table}")   # no error if it already exists
    print("OK folder", f"{VOLUME_RAW}/{table}")

# COMMAND ----------

# DBTITLE 1,Verify skeleton
# ============================================================================
# INPUT : schemas + volumes created above
# OUTPUT: verification report; FAILS if anything is missing
# ============================================================================
for schema in [SCHEMA_LANDING, SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD]:
    assert spark.catalog.schemaExists(f"{CATALOG}.{schema}"), f"missing schema {schema}"
    print("OK schema", schema)

for path in [VOLUME_RAW, VOLUME_CHECKPOINTS]:
    dbutils.fs.ls(path)   # fails loudly if the path doesn't exist
    print("OK volume", path)

print("\nSetup complete. Upload JSON files into:")
print(f"  {VOLUME_RAW}/<table>/ingestion_date=YYYY-MM-DD/")
print("then run 01_bronze_ingestion.")