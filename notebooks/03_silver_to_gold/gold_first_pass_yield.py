# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — First-Pass Yield (FPY)
# MAGIC
# MAGIC FPY = % of units produced that pass quality on the first try (no rework, no scrap).
# MAGIC One row per (line, shift_date, shift_id).

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema_silver", "demo_silver", "Silver schema")
dbutils.widgets.text("schema_gold",   "demo_gold",   "Gold schema")
CATALOG = dbutils.widgets.get("catalog")
SILVER = dbutils.widgets.get("schema_silver")
GOLD = dbutils.widgets.get("schema_gold")

# COMMAND ----------

from pyspark.sql import functions as F

events = spark.table(f"{CATALOG}.{SILVER}.equipment_events")

fpy = (
    events
    .withColumn("shift_date", F.to_date("ts"))
    .groupBy("shift_date", "shift_id", "line_id")
    .agg(
        F.sum("cycle_delta").alias("total_count"),
        F.sum("scrap_delta").alias("scrap_count"),
    )
    .withColumn("good_count", F.col("total_count") - F.col("scrap_count"))
    .withColumn("fpy", F.col("good_count") / F.col("total_count"))
)

(
    fpy.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD}.first_pass_yield")
)
print(f"Wrote gold.first_pass_yield: {spark.table(f'{CATALOG}.{GOLD}.first_pass_yield').count():,} rows")
