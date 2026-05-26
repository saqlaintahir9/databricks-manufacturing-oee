# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — OEE by shift
# MAGIC
# MAGIC The headline KPI table. One row per (line, shift_date, shift_id) with:
# MAGIC
# MAGIC * **Availability** = Run Time / Planned Production Time
# MAGIC * **Performance** = (Ideal Cycle × Total Count) / Run Time
# MAGIC * **Quality** = Good Count / Total Count
# MAGIC * **OEE** = A × P × Q
# MAGIC
# MAGIC Planned downtime is excluded from Planned Production Time (correct OEE math).

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema_silver", "demo_silver", "Silver schema")
dbutils.widgets.text("schema_gold",   "demo_gold",   "Gold schema")
CATALOG = dbutils.widgets.get("catalog")
SILVER = dbutils.widgets.get("schema_silver")
GOLD = dbutils.widgets.get("schema_gold")

# Ideal cycle time per line, seconds per unit. Source: line spec sheet.
IDEAL_CYCLE_S = {"line-1": 1.5, "line-2": 2.0, "line-3": 1.0}

# COMMAND ----------

from pyspark.sql import functions as F

events = spark.table(f"{CATALOG}.{SILVER}.equipment_events")
incidents = spark.table(f"{CATALOG}.{SILVER}.downtime_incidents")

# Per-shift totals
per_shift = (
    events
    .withColumn("shift_date", F.to_date("ts"))
    .groupBy("shift_date", "shift_id", "line_id")
    .agg(
        F.sum(F.when(F.col("is_running"), 1).otherwise(0)).alias("run_seconds"),
        F.count("*").alias("total_seconds"),
        F.sum("cycle_delta").alias("total_count"),
        F.sum("scrap_delta").alias("scrap_count"),
    )
)

planned_dt = (
    incidents
    .filter(F.col("classification") == "planned")
    .withColumn("shift_date", F.to_date("start_ts"))
    .groupBy("shift_date", "shift_id", "line_id")
    .agg(F.sum("duration_s").alias("planned_downtime_s"))
)

# Build the lookup of ideal cycle times
ideal_df = spark.createDataFrame(
    [(k, v) for k, v in IDEAL_CYCLE_S.items()],
    "line_id STRING, ideal_cycle_s DOUBLE",
)

oee = (
    per_shift
    .join(planned_dt, on=["shift_date", "shift_id", "line_id"], how="left")
    .join(ideal_df,  on="line_id", how="left")
    .withColumn("planned_downtime_s", F.coalesce("planned_downtime_s", F.lit(0)))
    # Planned Production Time = total scheduled - planned downtime
    .withColumn("ppt_s", F.col("total_seconds") - F.col("planned_downtime_s"))
    # Use try_divide everywhere — a shift with 0 run_seconds or 0 total_count
    # is real-world possible (line down all shift; quality undefined when nothing produced).
    .withColumn("availability", F.try_divide(F.col("run_seconds"), F.col("ppt_s")))
    .withColumn("performance",
        F.try_divide(F.col("ideal_cycle_s") * F.col("total_count"), F.col("run_seconds")))
    .withColumn("good_count", F.col("total_count") - F.col("scrap_count"))
    .withColumn("quality", F.try_divide(F.col("good_count"), F.col("total_count")))
    # OEE is NULL if any component is NULL — clearer than fake 0s
    .withColumn("oee", F.col("availability") * F.col("performance") * F.col("quality"))
    .select(
        "shift_date", "shift_id", "line_id",
        F.round("availability", 4).alias("availability"),
        F.round("performance", 4).alias("performance"),
        F.round("quality", 4).alias("quality"),
        F.round("oee", 4).alias("oee"),
        "run_seconds", "ppt_s", "planned_downtime_s",
        "total_count", "good_count", "scrap_count", "ideal_cycle_s",
    )
)

(
    oee.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD}.oee_by_shift")
)

print(f"Wrote gold.oee_by_shift: {spark.table(f'{CATALOG}.{GOLD}.oee_by_shift').count():,} rows")
display(spark.table(f"{CATALOG}.{GOLD}.oee_by_shift").orderBy("shift_date", "shift_id", "line_id"))
