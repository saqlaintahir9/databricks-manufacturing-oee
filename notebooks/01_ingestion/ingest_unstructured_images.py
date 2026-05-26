# Databricks notebook source
# MAGIC %md
# MAGIC # Auto Loader (binaryFile) — unstructured ingest
# MAGIC
# MAGIC Inspection cameras drop images; SOPs are PDFs; acoustic sensors emit WAV files.
# MAGIC All flow through the same pattern: **binary in Volumes, metadata in Delta**.
# MAGIC
# MAGIC Downstream you can run Mosaic AI Vision / Document AI / embedding models
# MAGIC on the binary content; the Delta metadata table is what Silver/Gold joins to.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema", "demo_bronze", "Bronze schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

INBOUND = f"/Volumes/{CATALOG}/{SCHEMA}/inbound/quality_images/"
TABLE = f"{CATALOG}.{SCHEMA}.quality_images"
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/inbound/_checkpoints/quality_images"

# COMMAND ----------

from pyspark.sql import functions as F

stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "binaryFile")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/schema")
    .option("pathGlobFilter", "*.{jpg,jpeg,png}")
    .load(INBOUND)
    # Convention: filename encodes line + product + capture-time:
    # line-1__SKU-1234__20260520T141532Z__0001.jpg
    .withColumn("filename", F.element_at(F.split("path", "/"), -1))
    .withColumn("parts", F.split(F.regexp_replace("filename", r"\.(jpg|jpeg|png)$", ""), "__"))
    .withColumn("line_id",      F.col("parts").getItem(0))
    .withColumn("sku",          F.col("parts").getItem(1))
    .withColumn("captured_utc", F.to_timestamp(F.col("parts").getItem(2), "yyyyMMdd'T'HHmmss'Z'"))
    .withColumn("seq",          F.col("parts").getItem(3))
    .select(
        "line_id", "sku", "captured_utc", "seq",
        F.col("path").alias("image_volume_path"),
        F.col("length").alias("size_bytes"),
        F.col("modificationTime").alias("file_modified_at"),
        F.col("content").alias("image_bytes"),    # raw binary — optional, drop for size
        F.current_timestamp().alias("_ingested_at"),
    )
)

(
    stream.writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT)
    .outputMode("append")
    .toTable(TABLE)
)

print(f"Streaming quality images → {TABLE}")
print(f"Drop files into: {INBOUND}")
print(f"Filename pattern: <line>__<sku>__<yyyyMMddTHHmmssZ>__<seq>.jpg")
