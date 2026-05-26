# Databricks notebook source
# MAGIC %md
# MAGIC # Auto Loader — file-based streaming ingest
# MAGIC
# MAGIC Reads PLC JSONL files dropping into the `inbound/plc/` Volume,
# MAGIC writes append-only to `bronze.plc_telemetry`. The most common ingestion
# MAGIC pattern for manufacturing — works for any source that drops files.
# MAGIC
# MAGIC Pair with `data_generator/opcua_simulator.py --emit-to volume`.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema", "demo_bronze", "Bronze schema")
dbutils.widgets.dropdown("trigger_mode", "availableNow",
                         ["availableNow", "continuous"],
                         "Trigger mode")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
TRIGGER_MODE = dbutils.widgets.get("trigger_mode")
INBOUND = f"/Volumes/{CATALOG}/{SCHEMA}/inbound/plc/"
TABLE = f"{CATALOG}.{SCHEMA}.plc_telemetry"
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/inbound/_checkpoints/plc_telemetry"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, TimestampType,
)

SCHEMA_PLC = StructType([
    StructField("timestamp_utc", TimestampType(), False),
    StructField("line_id",       StringType(),    False),
    StructField("machine_id",    StringType(),    False),
    StructField("tag",           StringType(),    False),
    StructField("value",         DoubleType(),    True),
    StructField("quality",       StringType(),    True),
    StructField("alarm_code",    StringType(),    True),
    StructField("shift_id",      StringType(),    True),
])

stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/schema")
    .option("cloudFiles.includeExistingFiles", "true")
    .schema(SCHEMA_PLC)
    .load(INBOUND)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

writer = (
    stream.writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT)
    .outputMode("append")
)

if TRIGGER_MODE == "availableNow":
    # One-shot batch — process everything currently in the inbound path and exit.
    query = writer.trigger(availableNow=True).toTable(TABLE)
    query.awaitTermination()
    print(f"availableNow batch complete. Rows now in {TABLE}: {spark.table(TABLE).count():,}")
else:
    # Continuous streaming — runs forever; use processingTime micro-batches.
    query = writer.trigger(processingTime="30 seconds").toTable(TABLE)
    print(f"Continuous streaming → {TABLE} (30s micro-batches)")

print(f"Checkpoint: {CHECKPOINT}")
print(f"Inbound:    {INBOUND}")
