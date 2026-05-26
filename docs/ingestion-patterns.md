# Ingestion patterns — pick what fits your plant

Manufacturing data lives in places — PLCs, SCADA historians, MES databases, ERPs, inspection cameras, SOP documents, supplier feeds. No single ingestion pattern covers all of them. This doc maps **every modern Databricks ingestion option** to the manufacturing scenario it solves best.

---

## Decision matrix (cheat sheet)

| You have… | Use… | Why |
|---|---|---|
| A Kafka or Kafka-compatible event stream | **Zerobus** | Fully managed, sub-second, no Connect cluster to babysit |
| OPC-UA / Modbus PLCs | **MQTT edge bridge → Zerobus** | Industrial protocols don't talk Kafka; bridge at the edge |
| Files (CSV / JSON / Parquet) landing in a Volume or S3 / ADLS / GCS | **Auto Loader** | Incremental, schema-evolving, handles late files |
| A SaaS source (Salesforce, Workday, ServiceNow, Workday) | **Lakeflow Connect** | Managed connector, no code, governance baked in |
| SQL Server / Oracle / PostgreSQL on-prem | **Lakeflow Connect (SQL Server)** or **JDBC pull job** | LFC for supported sources; JDBC for everything else |
| SAP S/4 HANA | **Databricks Replication Flows** (in Lakeflow Connect family) | Purpose-built for SAP table extraction |
| A one-time CSV / file dump | **Auto Loader (one-shot)** or **`COPY INTO`** | Idempotent, file-tracking built-in |
| A pile of inspection images / PDFs | **Auto Loader (binaryFile)** + Mosaic AI Vision/Document | Images live in Volumes; metadata in Delta |
| Existing Delta tables to reorganize | **Delta Sharing** (read) or **Apply Changes from snapshot** | No copies; live mirror or change-data-feed |
| Anything you want quality-checked, declared, observable | **Lakeflow Declarative Pipelines (DLT)** | Wrap any of the above with expectations + lineage |

Use this as a starting point — most real plants use 3-4 patterns side by side.

---

## Pattern 1 — Zerobus (streaming, managed)

**What it is:** Databricks-managed event ingestion with a Kafka-compatible API. No Kafka cluster to operate; you publish, Databricks lands it in Delta.

**Best for:** High-volume telemetry from gateways that can speak Kafka — Ignition Edge, AWS IoT Greengrass forwarding, KEPServerEX with Kafka plugin, custom edge collectors.

**Latency:** Sub-second event-to-Bronze.

**Notebook:** [`notebooks/01_ingestion/ingest_streaming_zerobus.py`](../notebooks/01_ingestion/ingest_streaming_zerobus.py)

**Trade-offs:**
- ✅ Zero infra to operate, autoscales, multi-region replicable
- ✅ Managed schema registry; producer SDKs in multiple languages
- ⚠️ Source must speak Kafka or be bridged (see Pattern 3)
- 💰 Charged per-GB ingested; cheap for telemetry workloads, watch on event-heavy patterns

---

## Pattern 2 — Auto Loader (file-based, streaming or batch)

**What it is:** A Spark Structured Streaming source that tracks files arriving in a Volume / S3 / ADLS / GCS and incrementally ingests new ones.

**Best for:** Any system that already drops files to object storage (MES nightly exports, ERP CSV dumps, third-party data feeds). Also the right choice for **unstructured data** (images, PDFs, audio) via `binaryFile`.

**Latency:** Seconds (event-driven) to minutes (polling).

**Notebook:** [`notebooks/01_ingestion/ingest_streaming_autoloader.py`](../notebooks/01_ingestion/ingest_streaming_autoloader.py)

**Trade-offs:**
- ✅ Schema inference + evolution out of the box
- ✅ Backfill mode for catch-up
- ✅ Handles late files correctly
- ⚠️ Needs the source to put files somewhere Databricks can see; not push-based

---

## Pattern 3 — MQTT / OPC-UA bridge → Zerobus

**What it is:** An edge collector (Ignition Edge, AWS IoT Greengrass, EMQX, HiveMQ Edge) speaks OPC-UA or Modbus to the PLC and publishes JSON to MQTT or Kafka. From there → Zerobus → Bronze.

**Best for:** Brownfield plants with legacy PLCs that will never speak Kafka. The 90% case in real manufacturing.

**Latency:** 1-5 seconds depending on edge buffering.

**Notebook:** [`notebooks/01_ingestion/ingest_iot_mqtt.py`](../notebooks/01_ingestion/ingest_iot_mqtt.py) (configuration recipe; the actual MQTT broker lives outside Databricks)

**Trade-offs:**
- ✅ Only realistic option for OPC-UA / Modbus / Profinet sources
- ✅ Edge buffer survives WAN outages — important for remote plants
- ⚠️ You operate the edge collector + broker (or pay a vendor for it)

---

## Pattern 4 — Lakeflow Connect (managed connectors)

**What it is:** Fully managed connectors for SaaS sources (Salesforce, Workday, ServiceNow, NetSuite) and managed DB sources (SQL Server, Snowflake, BigQuery, …). No code; configure in the UI or via bundle.

**Best for:** Anything in the connector catalog. Saves weeks of plumbing for ServiceNow asset master, Workday workforce data, Salesforce customer master.

**Latency:** Minutes (incremental CDC where supported).

**Notebook:** [`notebooks/01_ingestion/ingest_batch_lakeflow_connect.py`](../notebooks/01_ingestion/ingest_batch_lakeflow_connect.py)

**Trade-offs:**
- ✅ Zero-code, governance + lineage baked in
- ✅ CDC for sources that support it (SQL Server CT/CDC, Salesforce CDC)
- ⚠️ Limited to supported connectors; check the matrix
- 💰 Per-row pricing for SaaS connectors — model it for your volumes

---

## Pattern 5 — JDBC pull job

**What it is:** A scheduled job that runs Spark JDBC against a source database. The fallback when Lakeflow Connect doesn't support your source.

**Best for:** Legacy on-prem databases (Oracle, IBM DB2, Sybase, PostgreSQL). Specifically useful for SAP ECC tables not yet covered by Replication Flows.

**Latency:** Hours typically (batch).

**Notebook:** [`notebooks/01_ingestion/ingest_batch_jdbc_sap.py`](../notebooks/01_ingestion/ingest_batch_jdbc_sap.py)

**Trade-offs:**
- ✅ Universal — if it has a JDBC driver, Spark can read it
- ✅ Full control over partition columns and predicates
- ⚠️ Source DB takes load; coordinate with the DBA team
- ⚠️ No CDC by default; you have to track high-watermarks yourself (the notebook shows the pattern)

---

## Pattern 6 — SAP S/4 via Databricks Replication Flows

**What it is:** Lakeflow Connect's SAP-specific connector that uses the SAP-supported Operational Data Provisioning (ODP) API to extract tables incrementally.

**Best for:** SAP S/4 HANA (and ECC where ODP is available). The right answer if SAP is your source of master data + production orders.

**Notebook:** [`notebooks/01_ingestion/ingest_batch_replication_flows.py`](../notebooks/01_ingestion/ingest_batch_replication_flows.py)

**Trade-offs:**
- ✅ Endorsed by SAP (uses approved extraction interface)
- ✅ CDC out of the box for ODP-enabled tables
- ⚠️ Requires SAP ODP licensing + Basis-team setup
- ⚠️ Initial setup is heavier than other connectors

---

## Pattern 7 — Scheduled Job (Databricks Jobs)

**What it is:** A scheduled or triggered job that runs a notebook / Python script / SQL. Old-school, still the right answer sometimes.

**Best for:** Periodic API pulls (REST endpoints with no streaming support), one-off backfills, "ETL where I control everything."

**Notebook:** [`notebooks/01_ingestion/ingest_batch_scheduled.py`](../notebooks/01_ingestion/ingest_batch_scheduled.py)

**Trade-offs:**
- ✅ Maximum flexibility — write any logic
- ⚠️ You own retries, idempotency, schema evolution
- ⚠️ Cheapest pattern but most code

---

## Pattern 8 — Lakeflow Declarative Pipelines (DLT)

**What it is:** A declarative SQL/Python framework that wraps Auto Loader / Zerobus / JDBC and adds:
- Data-quality expectations
- Automatic lineage
- Incremental refresh
- Streaming + batch in one pipeline

**Best for:** When you want one of the patterns above PLUS automatic data-quality + observability. Most production deployments end up here.

**Notebook:** [`notebooks/05_orchestration/dlt_pipeline.py`](../notebooks/05_orchestration/dlt_pipeline.py)

**Trade-offs:**
- ✅ Quality expectations are first-class; bad rows quarantined automatically
- ✅ One spec → one DAG → one place to look at lineage
- ✅ Free for typical patterns (DLT compute pricing covers it)
- ⚠️ More structured than ad-hoc; takes a few hours to learn the model

---

## Unstructured data — special considerations

Manufacturing increasingly mixes structured telemetry with **unstructured** sources:

| Source | Volume | Recommended path |
|---|---|---|
| Inspection cameras (defect images) | TB-scale | Auto Loader `binaryFile` → Volumes + Delta metadata table → Mosaic AI Vision for inference |
| SOP / work-instruction PDFs | GB-scale | Auto Loader `binaryFile` → Volumes → Mosaic AI Document AI for extraction |
| Machine acoustic sensing (audio) | TB-scale | MQTT/S3 → Volumes → custom embedding model |
| CAD drawings | GB-scale | Auto Loader `binaryFile` → Volumes (search/embedding optional) |

The pattern is consistent: **binary in Volumes, metadata + extracted features in Delta**.

Notebook: [`notebooks/01_ingestion/ingest_unstructured_images.py`](../notebooks/01_ingestion/ingest_unstructured_images.py)

---

## Cost shape — quick comparison

| Pattern | Compute model | Storage | $$/event (rough) |
|---|---|---|---|
| Zerobus | Per-GB ingested | Delta in your storage | Low for telemetry |
| Auto Loader | Job/Pipeline compute | Delta in your storage | Lowest per-event for high-throughput |
| MQTT bridge | Edge gateway (third-party) + Zerobus | Delta | Slight premium for edge software |
| Lakeflow Connect (SaaS) | Per-row + compute | Delta | Higher per-row; trade-off vs build cost |
| JDBC pull | Job compute + source DB load | Delta | Compute-only; source DB cost separate |
| SAP Replication Flows | Per-row + compute | Delta | SAP licensing additional |
| Scheduled Jobs | Job compute | Delta | Cheapest per-event but most code |
| DLT | DLT compute (advanced edition for streaming) | Delta | Worth it for prod; expectations + lineage save labor |

---

## Recommended starting combination for OEE

If you're starting fresh and have a typical manufacturing data landscape, this combination covers ~95% of plants:

1. **PLC telemetry → MQTT bridge → Zerobus** (Pattern 3) — the high-volume real-time stream
2. **MES daily/hourly exports → Auto Loader** (Pattern 2) — shift logs, downtime codes
3. **ERP master data (products, BOM, routings) → Lakeflow Connect SAP** (Pattern 6) or **JDBC** (Pattern 5) — slow-changing reference data
4. **Inspection images → Auto Loader binaryFile** (unstructured) — quality data
5. **All four wrapped in one DLT pipeline** (Pattern 8) — observability + quality + lineage

This is what `notebooks/05_orchestration/dlt_pipeline.py` demonstrates.
