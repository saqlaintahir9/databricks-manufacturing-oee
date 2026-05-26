# Databricks notebook source
# MAGIC %md
# MAGIC # Zerobus — managed streaming ingest
# MAGIC
# MAGIC Use when PLC telemetry is published to a Zerobus topic (or any Kafka-
# MAGIC compatible producer). Zerobus lands events into Delta directly — you
# MAGIC don't run Structured Streaming on the consumer side.
# MAGIC
# MAGIC ## Setup (one-time, via Asset Bundle or UI)
# MAGIC 1. Create a Zerobus topic: `manufacturing.plc.events`
# MAGIC 2. Producer configuration on the gateway / edge:
# MAGIC    ```
# MAGIC    bootstrap.servers = <zerobus.databricks.com:9093>
# MAGIC    sasl.mechanism = OAUTHBEARER
# MAGIC    topic = manufacturing.plc.events
# MAGIC    ```
# MAGIC 3. Bind the topic to a Bronze table via the bundle resource (see
# MAGIC    `resources/pipelines/zerobus_bronze.yaml` in this repo).
# MAGIC
# MAGIC Zerobus then writes append-only to `bronze.plc_telemetry_zerobus`
# MAGIC with no consumer notebook running. This notebook is a placeholder for
# MAGIC any *post-ingest* projection if you want to materialize a tidier copy.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema", "demo_bronze", "Bronze schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

# Source: the table Zerobus is writing to (raw JSON payload column).
SRC = f"{CATALOG}.{SCHEMA}.plc_telemetry_zerobus_raw"
# Sink: projected, typed table that downstream Silver reads from.
DST = f"{CATALOG}.{SCHEMA}.plc_telemetry"

# COMMAND ----------

from pyspark.sql import functions as F

stream = (
    spark.readStream.table(SRC)
    .select(
        F.from_json(F.col("payload").cast("string"), "timestamp_utc TIMESTAMP, "
                    "line_id STRING, machine_id STRING, tag STRING, value DOUBLE, "
                    "quality STRING, alarm_code STRING, shift_id STRING")
         .alias("e"),
        F.col("offset").alias("_zerobus_offset"),
        F.col("ingestion_time").alias("_ingested_at"),
    )
    .select("e.*", "_zerobus_offset", "_ingested_at")
)

(
    stream.writeStream
    .format("delta")
    .option("checkpointLocation",
            f"/Volumes/{CATALOG}/{SCHEMA}/inbound/_checkpoints/plc_telemetry_zerobus")
    .outputMode("append")
    .toTable(DST)
)
