# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — downtime classification
# MAGIC
# MAGIC Joins equipment events to the downtime-codes reference table to label
# MAGIC each downtime stretch as **planned** (changeover, scheduled maint) or
# MAGIC **unplanned** (faults).
# MAGIC
# MAGIC Planned downtime is *excluded* from OEE availability — that's the most
# MAGIC commonly-missed nuance in OEE math.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema_silver", "demo_silver", "Silver schema")
CATALOG = dbutils.widgets.get("catalog")
SILVER = dbutils.widgets.get("schema_silver")

# COMMAND ----------

from pyspark.sql import functions as F, Window

# Reference table — loaded from resources/reference_data/downtime_codes.csv
# by notebooks/00_setup/01_load_reference_data.py
codes = spark.table(f"{CATALOG}.{SILVER}.downtime_codes")
events = spark.table(f"{CATALOG}.{SILVER}.equipment_events")

# Group consecutive-down events into downtime "incidents"
w_lm = Window.partitionBy("line_id", "machine_id").orderBy("ts")
runs = (
    events
    .filter(~F.col("is_running"))
    .withColumn("prev_alarm", F.lag("alarm_code").over(w_lm))
    .withColumn("new_incident", (F.col("alarm_code") != F.col("prev_alarm")).cast("int"))
    .withColumn("incident_id",
        F.concat_ws("-", "line_id", "machine_id",
                    F.sum("new_incident").over(w_lm.rowsBetween(Window.unboundedPreceding, 0))))
)

incidents = (
    runs.groupBy("line_id", "machine_id", "incident_id", "alarm_code", "shift_id")
    .agg(
        F.min("ts").alias("start_ts"),
        F.max("ts").alias("end_ts"),
    )
    .withColumn("duration_s",
        F.col("end_ts").cast("long") - F.col("start_ts").cast("long") + 1)
    .join(codes, on="alarm_code", how="left")
    .withColumn("classification",
        F.coalesce("classification", F.lit("unplanned")))
)

(
    incidents.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SILVER}.downtime_incidents")
)

print(f"Wrote silver.downtime_incidents: {spark.table(f'{CATALOG}.{SILVER}.downtime_incidents').count():,} rows")
