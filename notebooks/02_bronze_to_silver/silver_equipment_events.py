# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — equipment events
# MAGIC
# MAGIC Pivots Bronze (one row per tag emission) into a per-second equipment
# MAGIC state record per (line, machine), classifies running vs down, and
# MAGIC computes cycle deltas.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema_bronze", "demo_bronze", "Bronze schema")
dbutils.widgets.text("schema_silver", "demo_silver", "Silver schema")
CATALOG = dbutils.widgets.get("catalog")
BRONZE = dbutils.widgets.get("schema_bronze")
SILVER = dbutils.widgets.get("schema_silver")

# COMMAND ----------

from pyspark.sql import functions as F, Window

bronze = spark.table(f"{CATALOG}.{BRONZE}.plc_telemetry")

# Pivot tag values per (line, machine, second)
pivoted = (
    bronze
    .withColumn("ts", F.date_trunc("second", F.col("timestamp_utc")))
    .groupBy("line_id", "machine_id", "ts", "shift_id")
    .pivot("tag", ["cycle_count", "motor_current_A", "scrap_count"])
    .agg(F.max("value").alias("v"), F.max("alarm_code").alias("alarm"))
    .withColumn("alarm_code",
        F.coalesce(
            F.col("cycle_count_alarm"),
            F.col("motor_current_A_alarm"),
            F.col("scrap_count_alarm"),
        )
    )
    .select(
        "ts", "line_id", "machine_id", "shift_id",
        F.col("cycle_count_v").alias("cycle_count_cum"),
        F.col("motor_current_A_v").alias("motor_current_A"),
        F.col("scrap_count_v").alias("scrap_count_cum"),
        "alarm_code",
    )
)

# Compute cycle deltas per (line, machine)
w = Window.partitionBy("line_id", "machine_id").orderBy("ts")
events = (
    pivoted
    .withColumn("cycle_delta",
        F.greatest(F.lit(0), F.col("cycle_count_cum") - F.lag("cycle_count_cum").over(w)))
    .withColumn("scrap_delta",
        F.greatest(F.lit(0), F.col("scrap_count_cum") - F.lag("scrap_count_cum").over(w)))
    .withColumn("is_running", F.col("alarm_code").isNull())
)

(
    events.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SILVER}.equipment_events")
)

print(f"Wrote silver.equipment_events: {spark.table(f'{CATALOG}.{SILVER}.equipment_events').count():,} rows")
