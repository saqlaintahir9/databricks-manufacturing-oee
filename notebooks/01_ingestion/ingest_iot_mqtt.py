# Databricks notebook source
# MAGIC %md
# MAGIC # MQTT / OPC-UA bridge → Zerobus → Bronze
# MAGIC
# MAGIC Brownfield plants run OPC-UA / Modbus PLCs that don't speak Kafka.
# MAGIC The pattern: deploy an **edge collector** that bridges OPC-UA → MQTT → Kafka,
# MAGIC then publish into Zerobus.
# MAGIC
# MAGIC This notebook is a **configuration recipe** — the edge collector runs
# MAGIC outside Databricks. Choose one:
# MAGIC
# MAGIC | Edge product | Best for |
# MAGIC |---|---|
# MAGIC | **Ignition Edge MQTT** (Inductive Automation) | Most common in NA; rich OPC-UA + Sparkplug B |
# MAGIC | **AWS IoT Greengrass** | If already AWS-heavy; Lambdas at the edge |
# MAGIC | **HiveMQ Edge** | Open-source MQTT broker with PLC connectors |
# MAGIC | **EMQX Neuron** | Open-source IIoT gateway, OPC-UA + Modbus |
# MAGIC | **Litmus Edge** | Commercial; multi-protocol |
# MAGIC
# MAGIC ## Architecture
# MAGIC
# MAGIC ```
# MAGIC PLC (OPC-UA / Modbus)
# MAGIC   └─► Edge collector  (e.g. Ignition Edge, EMQX Neuron)
# MAGIC         └─► MQTT broker (e.g. HiveMQ, Mosquitto)
# MAGIC               └─► Kafka Connect MQTT source → Zerobus topic
# MAGIC                     └─► Bronze table (see ingest_streaming_zerobus.py)
# MAGIC ```
# MAGIC
# MAGIC ## Reference Sparkplug B payload (the JSON your bridge emits)
# MAGIC
# MAGIC ```json
# MAGIC {
# MAGIC   "timestamp": 1716000000000,
# MAGIC   "metrics": [
# MAGIC     {"name": "Line/1/Filler/CycleCount", "value": 12345, "type": "Int32", "quality": 192},
# MAGIC     {"name": "Line/1/Filler/MotorCurrent", "value": 14.8, "type": "Float", "quality": 192}
# MAGIC   ],
# MAGIC   "seq": 42
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC ## What to do in Databricks
# MAGIC 1. Create a Zerobus topic per plant: `manufacturing.<plant>.plc.events`
# MAGIC 2. Configure your edge collector / Kafka Connect to publish into it
# MAGIC 3. Use `ingest_streaming_zerobus.py` to project the raw payload into Bronze
# MAGIC 4. Add a Silver step to **explode Sparkplug B metrics** into one row per tag
# MAGIC    (template below)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sparkplug B → tag-per-row Silver projection (reference)
# MAGIC Place this in `02_bronze_to_silver/silver_sparkplug_explode.py` if you go
# MAGIC this route. Included here so the recipe is self-contained.

# COMMAND ----------

from pyspark.sql import functions as F

# bronze_table is whatever your Zerobus sink is named.
bronze_table = "manufacturing_oee.demo_bronze.plc_sparkplug_raw"

silver = (
    spark.readStream.table(bronze_table)
    .select(
        (F.col("timestamp") / 1000).cast("timestamp").alias("timestamp_utc"),
        F.explode(F.col("metrics")).alias("m"),
    )
    .select(
        "timestamp_utc",
        F.split(F.col("m.name"), "/").getItem(1).alias("line_id"),
        F.split(F.col("m.name"), "/").getItem(2).alias("machine_id"),
        F.split(F.col("m.name"), "/").getItem(3).alias("tag"),
        F.col("m.value").cast("double").alias("value"),
        F.when(F.col("m.quality") == 192, "Good").otherwise("Uncertain").alias("quality"),
    )
)

# Write to bronze.plc_telemetry so downstream Silver math is shared with the
# Auto Loader path.
(
    silver.writeStream
    .format("delta")
    .option("checkpointLocation",
            "/Volumes/manufacturing_oee/demo_bronze/inbound/_checkpoints/sparkplug_explode")
    .outputMode("append")
    .toTable("manufacturing_oee.demo_bronze.plc_telemetry")
)
