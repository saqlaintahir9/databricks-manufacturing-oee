# Databricks notebook source
# MAGIC %md
# MAGIC # SAP Replication Flows — Lakeflow Connect for SAP
# MAGIC
# MAGIC The endorsed path for SAP S/4 HANA (and ECC where ODP is enabled).
# MAGIC Uses SAP's **Operational Data Provisioning (ODP)** framework — the
# MAGIC same interface SAP BW and BTP use.
# MAGIC
# MAGIC ## Why Replication Flows (vs JDBC against SAP tables)
# MAGIC * ✅ SAP-endorsed extraction path (audit + support story)
# MAGIC * ✅ CDC out of the box for ODP-enabled providers
# MAGIC * ✅ Handles SAP cluster tables, pool tables, transparent tables uniformly
# MAGIC * ⚠️ Requires SAP-side setup (ODP enablement, RFC user, transports)
# MAGIC * ⚠️ Licensing through SAP — coordinate with the Basis team
# MAGIC
# MAGIC ## Manufacturing-relevant SAP objects
# MAGIC | Object | Description | Refresh |
# MAGIC |---|---|---|
# MAGIC | `AUFK` | Order master data | CDC |
# MAGIC | `AFKO` | Order header (production) | CDC |
# MAGIC | `AFPO` | Order item (production) | CDC |
# MAGIC | `MARA` | Material master | Snapshot daily |
# MAGIC | `MARC` | Plant-specific material | Snapshot daily |
# MAGIC | `MARD` | Storage location stock | CDC |
# MAGIC | `EKPO` | Purchase order item | CDC |
# MAGIC | `2LIS_03_BF` | Material movements (extractor) | CDC |
# MAGIC | `2LIS_04_P_MATNR` | Process order extractor | CDC |
# MAGIC
# MAGIC ## Setup (one-time)
# MAGIC 1. Workspace → Data Ingestion → **Add data** → **SAP**
# MAGIC 2. Connection: SAP system, RFC port (typically 3300/3301), RFC user
# MAGIC 3. Pick ODP objects (extractors) — see table above
# MAGIC 4. Choose destination: `manufacturing_oee.demo_bronze.sap_<object>`
# MAGIC 5. Schedule: continuous (delta) or daily (full)
# MAGIC
# MAGIC ## Bundle resource (committed in `resources/lakeflow_connect/sap_replication.yaml`)

# COMMAND ----------

# Verify Replication-Flows tables are landing
for table in ("sap_afko", "sap_afpo", "sap_mara", "sap_marc"):
    fq = f"manufacturing_oee.demo_bronze.{table}"
    try:
        n = spark.table(fq).count()
        print(f"  ✓ {fq} — {n:,} rows")
    except Exception as e:
        print(f"  ✗ {fq} — not landed yet")
