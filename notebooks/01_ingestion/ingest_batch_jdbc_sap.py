# Databricks notebook source
# MAGIC %md
# MAGIC # JDBC pull — legacy / unsupported DB sources
# MAGIC
# MAGIC The fallback when Lakeflow Connect doesn't cover your source. Examples:
# MAGIC * Oracle 11g operational data
# MAGIC * DB2 / Sybase legacy MES databases
# MAGIC * SAP ECC tables not exposed via ODP/Replication Flows
# MAGIC * Internal homegrown PostgreSQL
# MAGIC
# MAGIC ## Pattern — incremental pull with high-watermark
# MAGIC
# MAGIC The recipe:
# MAGIC 1. Maintain a `_watermarks` table tracking max(timestamp) per source
# MAGIC 2. Pull only rows newer than the watermark
# MAGIC 3. Merge into Bronze
# MAGIC 4. Update the watermark
# MAGIC
# MAGIC Schedule via Databricks Jobs (hourly / daily depending on freshness need).

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema",  "demo_bronze",       "Bronze schema")
dbutils.widgets.text("jdbc_url", "jdbc:sqlserver://mes-db.plant.internal:1433;databaseName=MES", "JDBC URL")
dbutils.widgets.text("table_source", "dbo.production_orders", "Source table")
dbutils.widgets.text("table_dest",   "erp_production_orders", "Bronze table")
dbutils.widgets.text("watermark_col", "modified_at", "High-watermark column")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
JDBC_URL = dbutils.widgets.get("jdbc_url")
SRC = dbutils.widgets.get("table_source")
DST_TABLE = f"{CATALOG}.{SCHEMA}.{dbutils.widgets.get('table_dest')}"
HW_COL = dbutils.widgets.get("watermark_col")
WM_TABLE = f"{CATALOG}.{SCHEMA}._watermarks"

# Credentials should come from a Databricks Secret scope — NEVER hard-coded.
JDBC_USER = dbutils.secrets.get(scope="manufacturing_oee", key="jdbc_user")
JDBC_PASS = dbutils.secrets.get(scope="manufacturing_oee", key="jdbc_password")

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# Ensure watermark table exists
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {WM_TABLE} (
    table_name STRING,
    high_watermark TIMESTAMP
  ) USING DELTA
""")

# Read current watermark (default to year 2000 on first run)
wm_row = spark.sql(
    f"SELECT high_watermark FROM {WM_TABLE} WHERE table_name = '{SRC}'"
).collect()
wm = wm_row[0]["high_watermark"] if wm_row else None

predicate = f"{HW_COL} > '{wm}'" if wm else "1=1"
print(f"Pulling {SRC} where {predicate}")

# COMMAND ----------

df = (
    spark.read.format("jdbc")
    .option("url", JDBC_URL)
    .option("user", JDBC_USER)
    .option("password", JDBC_PASS)
    .option("dbtable", f"(SELECT * FROM {SRC} WHERE {predicate}) src")
    .option("fetchsize", "10000")
    .load()
    .withColumn("_ingested_at", F.current_timestamp())
)
n = df.count()
print(f"Pulled {n:,} rows from {SRC}")

if n > 0:
    # Append to Bronze (Bronze is append-only; Silver handles dedup/merge)
    df.write.format("delta").mode("append").saveAsTable(DST_TABLE)

    # Update watermark
    new_wm = df.agg(F.max(HW_COL)).collect()[0][0]
    spark.sql(f"""
      MERGE INTO {WM_TABLE} t
      USING (SELECT '{SRC}' AS table_name, TIMESTAMP'{new_wm}' AS high_watermark) s
      ON t.table_name = s.table_name
      WHEN MATCHED THEN UPDATE SET high_watermark = s.high_watermark
      WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"Updated watermark for {SRC} → {new_wm}")
