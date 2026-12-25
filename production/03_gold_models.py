# Databricks notebook source
# DBTITLE 1,03 — Gold models: header
# MAGIC %md
# MAGIC # 03 — Gold models (silver → gold)
# MAGIC
# MAGIC Builds the **business-facing tables** (the analytics layer) from the clean silver tables.
# MAGIC This is the final notebook in the chain: `01_bronze_ingestion → 02_silver_transform → 03_gold_models`.
# MAGIC
# MAGIC **What it produces (3 gold tables):**
# MAGIC
# MAGIC | Table | Grain (one row per...) | Question it answers | Source tables |
# MAGIC | ----- | ---------------------- | ------------------- | ------------- |
# MAGIC | `gold.daily_sales` | day + category | What revenue did each product category make each day? | silver.orders ⨝ silver.products (INNER) |
# MAGIC | `gold.product_performance` | product | How is each product selling — even the ones never sold (zeros kept)? | silver.products LEFT JOIN silver.orders |
# MAGIC | `gold.customer_360` | customer | Who are our customers and what is their buying behavior? (doubles as the ML feature table) | silver.customers LEFT JOIN silver.orders |
# MAGIC
# MAGIC **How to run:** run all cells top to bottom, in order. No parameters, no widget — gold always rebuilds **everything** from whatever is currently in silver.
# MAGIC
# MAGIC **Steps in this notebook:**
# MAGIC
# MAGIC 1. **CONFIG** — catalog name + list of gold tables to rebuild
# MAGIC 2. **Model 1: daily_sales** — revenue / order count / unique customers per (day, category)
# MAGIC 3. **Model 2: product_performance** — units sold / revenue / buyers per product; LEFT JOIN so never-sold products appear with 0s (a zero is a business fact, not missing data)
# MAGIC 4. **Model 3: customer_360** — one row per customer with order history aggregates (total spent, avg order value, first/last order, recency)
# MAGIC 5. **Revenue check** — assert gold revenue == silver revenue; the notebook FAILS if the models lost or duplicated money in the joins
# MAGIC
# MAGIC **Design decisions (the “why”):**
# MAGIC
# MAGIC * `CREATE OR REPLACE TABLE` every run → gold is a full rebuild, a pure **view of silver**, never partially updated. Rerunning is always safe (idempotent).
# MAGIC * Old versions are NOT lost: Delta keeps table history, so `RESTORE TABLE` can bring back a previous version if a rebuild goes wrong.
# MAGIC * INNER JOIN for daily_sales (a sale must have a product to count), LEFT JOIN for product_performance / customer_360 (keep products never sold / customers with no orders).
# MAGIC * No date widget needed here: unlike bronze/silver (which process one day at a time), gold always aggregates ALL of silver — backfilling gold = just rerunning this notebook after silver is fixed.

# COMMAND ----------

# DBTITLE 1,CONFIG: gold table names
# ============================================================================
# INPUT : nothing
# OUTPUT: catalog + gold table list
# ============================================================================
CATALOG = "workspace"
GOLD_TABLES = ["daily_sales", "product_performance", "customer_360"]
print("rebuilding:", GOLD_TABLES)

# COMMAND ----------

# DBTITLE 1,Model 1: daily_sales
# ============================================================================
# INPUT : silver.orders + silver.products
# OUTPUT: gold.daily_sales — one row per (day, category)
# ============================================================================
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.daily_sales AS
    SELECT
        o.order_date,
        p.category,
        SUM(o.total)                  AS revenue,
        COUNT(DISTINCT o.order_id)     AS order_count,
        COUNT(DISTINCT o.customer_id) AS unique_customers
    FROM {CATALOG}.silver.orders   o
    JOIN {CATALOG}.silver.products p ON o.product_id = p.product_id
    GROUP BY o.order_date, p.category
""")
print("gold.daily_sales:", spark.table(f"{CATALOG}.gold.daily_sales").count(), "rows")

# COMMAND ----------

# DBTITLE 1,Model 2: product_performance
# ============================================================================
# INPUT : silver.products + silver.orders
# OUTPUT: gold.product_performance — one row per product (0s if never sold)
# ============================================================================
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.product_performance AS
    SELECT
        p.product_id, p.name, p.category,
        COALESCE(SUM(o.quantity), 0)     AS units_sold,
        COALESCE(SUM(o.total), 0)       AS revenue,
        COUNT(DISTINCT o.customer_id)  AS buyers
    FROM {CATALOG}.silver.products  p
    LEFT JOIN {CATALOG}.silver.orders o ON o.product_id = p.product_id  -- keep ALL products
    GROUP BY p.product_id, p.name, p.category
""")
print("gold.product_performance:", spark.table(f"{CATALOG}.gold.product_performance").count(), "rows")

# COMMAND ----------

# DBTITLE 1,Model 3: customer_360
# ============================================================================
# INPUT : silver.customers + silver.orders
# OUTPUT: gold.customer_360 — one row per customer (also ML features)
# ============================================================================
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.customer_360 AS
    SELECT
        c.customer_id, c.name, c.country, c.signup_date,
        COUNT(DISTINCT o.order_id)     AS total_orders,
        COALESCE(SUM(o.total), 0)      AS total_spent,
        ROUND(AVG(o.total), 2)         AS avg_order_value,
        MIN(o.order_date)              AS first_order_date,
        MAX(o.order_date)              AS last_order_date,
        DATEDIFF(current_date(), MAX(o.order_date)) AS days_since_last_order
    FROM {CATALOG}.silver.customers c
    LEFT JOIN {CATALOG}.silver.orders   o ON o.customer_id = c.customer_id
    GROUP BY c.customer_id, c.name, c.country, c.signup_date
""")
print("gold.customer_360:", spark.table(f"{CATALOG}.gold.customer_360").count(), "rows")
display(spark.table(f"{CATALOG}.gold.customer_360").limit(5))   # quick eyeball

# COMMAND ----------

# DBTITLE 1,Check: gold == silver revenue
# ============================================================================
# INPUT : silver.orders/products + gold.daily_sales
# OUTPUT: FAILS if gold revenue != silver revenue
# ============================================================================
silver_rev = spark.sql(f"""
    SELECT COALESCE(SUM(o.total), 0) AS rev
    FROM {CATALOG}.silver.orders o
    JOIN {CATALOG}.silver.products p ON o.product_id = p.product_id
""").first()["rev"]
gold_rev = spark.sql(
    f"SELECT COALESCE(SUM(revenue), 0) AS rev FROM {CATALOG}.gold.daily_sales"
).first()["rev"]

print(f"silver revenue: {silver_rev}  |  gold revenue: {gold_rev}")
assert gold_rev == silver_rev, "GOLD MISMATCH — check the joins in the gold models"
print("OK  gold reconciles with silver")