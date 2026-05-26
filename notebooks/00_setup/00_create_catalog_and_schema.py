# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Catalog + schema bootstrap
# MAGIC Creates the Unity Catalog catalog + 3 schemas (`bronze`, `silver`, `gold`)
# MAGIC and the inbound Volume for file-based ingestion.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Unity Catalog name")
dbutils.widgets.text("base_schema", "demo", "Base schema label (becomes <label>_bronze / _silver / _gold)")

CATALOG = dbutils.widgets.get("catalog")
BASE = dbutils.widgets.get("base_schema")

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
for layer in ("bronze", "silver", "gold"):
    schema = f"{BASE}_{layer}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{schema}`")
    print(f"  ✓ {CATALOG}.{schema}")

# COMMAND ----------

# Volume for inbound files (PLC JSONL, MES CSVs, inspection images, SOP PDFs).
VOLUME_PATHS = ["inbound/plc", "inbound/mes", "inbound/erp", "inbound/quality_images", "inbound/sops"]
schema = f"{BASE}_bronze"
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{schema}`.inbound")
print(f"  ✓ Volume {CATALOG}.{schema}.inbound created")
print(f"  Path: /Volumes/{CATALOG}/{schema}/inbound/")
print(f"  Recommended subdirs (create on first upload): {', '.join(VOLUME_PATHS)}")
