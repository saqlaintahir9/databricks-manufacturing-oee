# Databricks notebook source
# MAGIC %md
# MAGIC # Lakeflow Connect — managed SaaS / DB ingestion
# MAGIC
# MAGIC Use for sources where Databricks ships a managed connector. No code on
# MAGIC the consumer side — you configure once, Lakeflow lands the data.
# MAGIC
# MAGIC ## Manufacturing-relevant connectors today
# MAGIC | Connector | Use case |
# MAGIC |---|---|
# MAGIC | **SQL Server** | MES databases, on-prem operational data |
# MAGIC | **Salesforce** | Customer + service-call data (after-sales) |
# MAGIC | **ServiceNow** | Asset CMDB, maintenance tickets |
# MAGIC | **Workday** | Workforce, labor cost allocation |
# MAGIC | **Google BigQuery** / **Snowflake** | If you're consolidating another lake |
# MAGIC
# MAGIC ## How to set up (UI or bundle)
# MAGIC 1. Workspace → **Data Ingestion** → **Add data** → select connector
# MAGIC 2. Configure source connection (host / OAuth / service account)
# MAGIC 3. Choose tables to ingest + destination catalog/schema
# MAGIC 4. Pick **continuous** (CDC) or **scheduled** (snapshot)
# MAGIC 5. Lakeflow creates an Asset Bundle resource you can commit
# MAGIC
# MAGIC ## Bundle example — see `resources/lakeflow_connect/`
# MAGIC ```yaml
# MAGIC resources:
# MAGIC   ingestion_pipelines:
# MAGIC     mes_sqlserver_to_bronze:
# MAGIC       definition:
# MAGIC         connection_name: mes_sqlserver_conn
# MAGIC         ingestion_definition:
# MAGIC           objects:
# MAGIC             - table:
# MAGIC                 source_catalog: mes
# MAGIC                 source_schema: dbo
# MAGIC                 source_table: shift_log
# MAGIC                 destination_catalog: manufacturing_oee
# MAGIC                 destination_schema: demo_bronze
# MAGIC                 destination_table: mes_shift_log
# MAGIC                 table_configuration:
# MAGIC                   scd_type: SCD_TYPE_1
# MAGIC ```
# MAGIC
# MAGIC This notebook is intentionally light on code — the value of Lakeflow
# MAGIC Connect is that the ingestion is **declarative, not code-y**.

# COMMAND ----------

# Verify Lakeflow Connect tables are landing
CATALOG = "manufacturing_oee"
SCHEMA = "demo_bronze"
for table in ("mes_shift_log", "mes_downtime_codes", "mes_quality_events"):
    fq = f"`{CATALOG}`.`{SCHEMA}`.`{table}`"
    try:
        n = spark.table(fq).count()
        print(f"  ✓ {fq} — {n:,} rows")
    except Exception as e:
        print(f"  ✗ {fq} — not landed yet: {e}")
