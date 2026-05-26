# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — downtime Pareto
# MAGIC
# MAGIC The "biggest losers" table. One row per (line, alarm_code) with total
# MAGIC duration and Pareto rank. Drives the standard "top 5 causes of unplanned
# MAGIC downtime this week" view that every plant manager wants.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema_silver", "demo_silver", "Silver schema")
dbutils.widgets.text("schema_gold",   "demo_gold",   "Gold schema")
CATALOG = dbutils.widgets.get("catalog")
SILVER = dbutils.widgets.get("schema_silver")
GOLD = dbutils.widgets.get("schema_gold")

# COMMAND ----------

from pyspark.sql import functions as F, Window

incidents = spark.table(f"{CATALOG}.{SILVER}.downtime_incidents")

pareto = (
    incidents
    .filter(F.col("classification") == "unplanned")
    .withColumn("shift_date", F.to_date("start_ts"))
    .groupBy("shift_date", "line_id", "alarm_code", "description")
    .agg(
        F.sum("duration_s").alias("total_downtime_s"),
        F.count("*").alias("incident_count"),
        F.avg("duration_s").alias("avg_incident_duration_s"),
    )
    .withColumn(
        "rank_in_line_day",
        F.row_number().over(
            Window.partitionBy("shift_date", "line_id").orderBy(F.col("total_downtime_s").desc())
        ),
    )
)

(
    pareto.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD}.downtime_pareto")
)

print(f"Wrote gold.downtime_pareto: {spark.table(f'{CATALOG}.{GOLD}.downtime_pareto').count():,} rows")
