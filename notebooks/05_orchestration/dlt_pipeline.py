# Databricks notebook source
# MAGIC %md
# MAGIC # Lakeflow Declarative Pipelines (DLT) — full Bronze→Silver→Gold
# MAGIC
# MAGIC Replaces the standalone Silver/Gold notebooks with one declarative
# MAGIC spec. Benefits:
# MAGIC * **Quality expectations** — bad rows quarantined, not silently swallowed
# MAGIC * **Lineage** — every Gold metric traces back to source events automatically
# MAGIC * **Streaming + batch in one spec**
# MAGIC * **Incremental refresh** — DLT figures out what to reprocess
# MAGIC
# MAGIC Deploy via `resources/pipelines/oee_dlt_pipeline.yaml` in the bundle.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F, Window

CATALOG = spark.conf.get("oee.catalog", "manufacturing_oee")
BRONZE = spark.conf.get("oee.schema_bronze", "demo_bronze")
SILVER = spark.conf.get("oee.schema_silver", "demo_silver")

# COMMAND ----------
# MAGIC %md ## Bronze (streaming, Auto Loader)

@dlt.table(
    name="bronze_plc_telemetry",
    comment="Raw PLC telemetry events ingested from the inbound Volume.",
)
@dlt.expect_or_drop("non_null_ts", "timestamp_utc IS NOT NULL")
@dlt.expect("known_line", "line_id IN ('line-1','line-2','line-3')")
def bronze_plc_telemetry():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation",
                f"/Volumes/{CATALOG}/{BRONZE}/inbound/_dlt_schema/plc")
        .load(f"/Volumes/{CATALOG}/{BRONZE}/inbound/plc/")
        .withColumn("_ingested_at", F.current_timestamp())
    )

# COMMAND ----------
# MAGIC %md ## Silver — equipment events (pivoted, per-second state)

@dlt.table(
    name="silver_equipment_events",
    comment="Per-second equipment state per (line, machine). is_running, cycle_delta, alarm_code.",
)
@dlt.expect("non_null_line", "line_id IS NOT NULL")
def silver_equipment_events():
    bronze = dlt.readStream("bronze_plc_telemetry")
    pivoted = (
        bronze
        .withColumn("ts", F.date_trunc("second", F.col("timestamp_utc")))
        .groupBy("line_id", "machine_id", "ts", "shift_id")
        .pivot("tag", ["cycle_count", "motor_current_A", "scrap_count"])
        .agg(F.max("value").alias("v"), F.max("alarm_code").alias("alarm"))
        .withColumn("alarm_code",
            F.coalesce(F.col("cycle_count_alarm"),
                       F.col("motor_current_A_alarm"),
                       F.col("scrap_count_alarm")))
        .select(
            "ts", "line_id", "machine_id", "shift_id",
            F.col("cycle_count_v").alias("cycle_count_cum"),
            F.col("motor_current_A_v").alias("motor_current_A"),
            F.col("scrap_count_v").alias("scrap_count_cum"),
            "alarm_code",
        )
    )
    w = Window.partitionBy("line_id", "machine_id").orderBy("ts")
    return (
        pivoted
        .withColumn("cycle_delta",
            F.greatest(F.lit(0), F.col("cycle_count_cum") - F.lag("cycle_count_cum").over(w)))
        .withColumn("scrap_delta",
            F.greatest(F.lit(0), F.col("scrap_count_cum") - F.lag("scrap_count_cum").over(w)))
        .withColumn("is_running", F.col("alarm_code").isNull())
    )

# COMMAND ----------
# MAGIC %md ## Gold — OEE by shift

@dlt.table(
    name="gold_oee_by_shift",
    comment="One row per (line, shift_date, shift_id). A x P x Q = OEE, with planned downtime excluded from PPT.",
)
@dlt.expect("oee_in_range", "oee >= 0 AND oee <= 1")
def gold_oee_by_shift():
    events = dlt.read("silver_equipment_events")
    # NOTE: production version joins to silver.downtime_incidents for planned-downtime exclusion;
    # simplified here for clarity. See notebooks/03_silver_to_gold/gold_oee_by_shift.py for the full version.
    ideal = spark.createDataFrame(
        [("line-1", 1.5), ("line-2", 2.0), ("line-3", 1.0)],
        "line_id STRING, ideal_cycle_s DOUBLE",
    )
    return (
        events
        .withColumn("shift_date", F.to_date("ts"))
        .groupBy("shift_date", "shift_id", "line_id")
        .agg(
            F.sum(F.when(F.col("is_running"), 1).otherwise(0)).alias("run_seconds"),
            F.count("*").alias("ppt_s"),
            F.sum("cycle_delta").alias("total_count"),
            F.sum("scrap_delta").alias("scrap_count"),
        )
        .join(ideal, on="line_id")
        .withColumn("availability", F.col("run_seconds") / F.col("ppt_s"))
        .withColumn("performance",
            (F.col("ideal_cycle_s") * F.col("total_count")) / F.col("run_seconds"))
        .withColumn("good_count", F.col("total_count") - F.col("scrap_count"))
        .withColumn("quality", F.col("good_count") / F.col("total_count"))
        .withColumn("oee", F.col("availability") * F.col("performance") * F.col("quality"))
        .select(
            "shift_date", "shift_id", "line_id",
            F.round("availability", 4).alias("availability"),
            F.round("performance", 4).alias("performance"),
            F.round("quality", 4).alias("quality"),
            F.round("oee", 4).alias("oee"),
            "run_seconds", "ppt_s", "total_count", "good_count", "scrap_count", "ideal_cycle_s",
        )
    )
