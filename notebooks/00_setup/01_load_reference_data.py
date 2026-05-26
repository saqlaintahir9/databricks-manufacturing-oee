# Databricks notebook source
# MAGIC %md
# MAGIC # Load reference data
# MAGIC
# MAGIC Reads CSVs from `resources/reference_data/` (uploaded to a Volume) into
# MAGIC Silver tables that the Bronze→Silver transforms join against.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema_silver", "demo_silver", "Silver schema")
dbutils.widgets.text("ref_volume", "", "Volume path holding the CSVs (or blank to load inline)")
CATALOG = dbutils.widgets.get("catalog")
SILVER = dbutils.widgets.get("schema_silver")
REF_VOL = dbutils.widgets.get("ref_volume")

# COMMAND ----------

# Downtime codes
if REF_VOL:
    codes_df = spark.read.option("header", "true").csv(f"{REF_VOL}/downtime_codes.csv")
else:
    # Inline fallback — keep in sync with resources/reference_data/downtime_codes.csv
    codes_df = spark.createDataFrame([
        ("A001", "Filler low pressure",          "filler",     "unplanned"),
        ("A002", "Capper torque out of range",   "capper",     "unplanned"),
        ("A003", "Label feed jam",               "labeler",    "unplanned"),
        ("A004", "Palletizer arm fault",         "palletizer", "unplanned"),
        ("A005", "Conveyor E-stop",              "conveyor",   "unplanned"),
        ("A006", "Vision system reject",         "quality",    "unplanned"),
        ("A007", "Material starvation upstream", "material",   "unplanned"),
        ("A008", "Bottle jam at outfeed",        "conveyor",   "unplanned"),
        ("A009", "Cap supply empty",             "material",   "unplanned"),
        ("A010", "Scheduled changeover",         "planned",    "planned"),
    ], "alarm_code STRING, description STRING, category STRING, classification STRING")

codes_df.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SILVER}.downtime_codes")
print(f"Wrote silver.downtime_codes: {codes_df.count()} rows")
