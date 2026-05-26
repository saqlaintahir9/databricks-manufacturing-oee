# Databricks Manufacturing OEE Reference

**Real-time Overall Equipment Effectiveness (OEE) on Databricks, end-to-end.**
A practical, runnable Medallion Architecture reference for the manufacturing sector — covering every modern Databricks ingestion pattern (Zerobus, Lakeflow Connect, Declarative Pipelines, Auto Loader, JDBC, MQTT/IoT, batch jobs) so you can pick the path that fits your plant.

> *"From PLC tag to plant-manager question — without writing a dashboard."*

---

## 🎯 Business problem in one paragraph

OEE — **Availability × Performance × Quality** — is the single most-quoted KPI in every plant on earth. World-class is 85%+. The reality at most factories is 50–60%. **A 5-point OEE improvement on a $50M/year line is ~$2.5M/year of recovered margin.** Today most manufacturers calculate OEE weekly in Excel from MES exports — a 5-day lag, no root-cause visibility, and a single analyst as the bottleneck. This repo shows how to build **real-time OEE on a Databricks Lakehouse**, with a Genie space so any shift supervisor can ask *"why did Line 3's OEE drop yesterday?"* in plain English. The full business case is in [`docs/business-problem.md`](docs/business-problem.md).

---

## 🏗 Architecture at a glance

![Architecture](docs/architecture.png)

| Layer | What it is | Tables produced |
|---|---|---|
| **Sources** | PLC/SCADA, MES, ERP, quality inspection cameras, SOP PDFs | — |
| **Ingestion** | 8 patterns covered — Zerobus, Lakeflow Connect, Auto Loader, MQTT bridge, JDBC, batch jobs, scheduled triggers, unstructured pipelines | — |
| **Bronze** | Raw, append-only, exact-replica of source events | `bronze.plc_telemetry`, `bronze.mes_events`, `bronze.erp_orders`, `bronze.quality_images` |
| **Silver** | Cleaned, deduplicated, classified (planned vs unplanned downtime), schema-enforced, shift-aligned | `silver.equipment_events`, `silver.downtime_reasons`, `silver.quality_inspections`, `silver.shifts` |
| **Gold** | KPI tables ready for analytics + Genie | `gold.oee_by_shift`, `gold.downtime_pareto`, `gold.first_pass_yield` |
| **Consumption** | Genie space (NL→SQL), Lakeview dashboard, Databricks App (floor view), alerts | — |

Full ingestion menu: see [`docs/ingestion-patterns.md`](docs/ingestion-patterns.md).

---

## 🚀 Quick start (5 minutes, no real PLC needed)

```bash
# 1) Clone
git clone https://github.com/YOUR-ORG/databricks-manufacturing-oee.git
cd databricks-manufacturing-oee

# 2) Configure
cp resources/dev.tfvars.example resources/dev.tfvars   # set catalog/schema/host
databricks configure --profile dev                     # if you haven't already

# 3) Deploy the bundle (catalog + schema + jobs + DLT pipeline + Genie space)
databricks bundle validate --target dev
databricks bundle deploy   --target dev

# 4) Generate synthetic OPC-UA data (3-line bottling plant, 1 day = 30 seconds)
python data_generator/opcua_simulator.py --emit-to volume \
  --volume /Volumes/<catalog>/<schema>/inbound/plc/ \
  --speed 2880x

# 5) Watch OEE roll up
# Open the deployed Lakeview dashboard, or query directly:
databricks sql "SELECT shift_start, line_id, oee_pct FROM gold.oee_by_shift ORDER BY shift_start DESC LIMIT 10"
```

That's it. The synthetic generator emits realistic events (cycle counts, alarm codes, motor current, scrap flags) at 2880× speed so you see a full day of OEE roll up in 30 seconds.

---

## 📂 Repo layout

```
.
├── README.md                          ← you are here
├── docs/
│   ├── architecture.png               ← rendered diagram
│   ├── architecture.py                ← mingrammer source (regenerate any time)
│   ├── business-problem.md            ← the $ case + persona stories
│   ├── ingestion-patterns.md          ← when to use each ingestion option
│   └── genie-space-design.md          ← curated tables + benchmark questions
├── data_generator/
│   ├── opcua_simulator.py             ← simulated PLC telemetry
│   ├── mes_event_generator.py         ← simulated MES events
│   ├── erp_batch_generator.py         ← simulated SAP order extract
│   └── inspection_image_generator.py  ← simulated defect images
├── notebooks/
│   ├── 00_setup/                      ← catalog/schema/volumes
│   ├── 01_ingestion/                  ← 8 ingestion patterns, one file each
│   ├── 02_bronze_to_silver/           ← cleaning, classification, shift alignment
│   ├── 03_silver_to_gold/             ← OEE math, Pareto, FPY
│   ├── 04_genie/                      ← Genie space build + benchmark eval
│   └── 05_orchestration/              ← Lakeflow Declarative Pipelines
├── resources/                         ← Asset Bundle resources (jobs, pipelines, ref data)
├── tests/                             ← pytest for OEE math
├── databricks.yml                     ← Asset Bundle root
└── .github/workflows/                 ← CI: lint + bundle validate on PRs
```

---

## 🧩 Pick your ingestion path

Every manufacturer's data landscape is different. This repo demonstrates **all 8 modern Databricks ingestion patterns** against the same OEE use case, so you can pick the one that matches your source systems:

| Pattern | Best for | Latency | This repo's example |
|---|---|---|---|
| **Zerobus** | High-throughput event streams (Kafka-compatible, fully managed) | sub-second | `notebooks/01_ingestion/ingest_streaming_zerobus.py` |
| **Auto Loader** | Files dropped to a Volume / S3 / ADLS | seconds | `notebooks/01_ingestion/ingest_streaming_autoloader.py` |
| **MQTT bridge → Zerobus** | OPC-UA / Modbus / industrial protocols via edge gateway | seconds | `notebooks/01_ingestion/ingest_iot_mqtt.py` |
| **Lakeflow Connect** | SaaS systems (Salesforce, Workday, ServiceNow) and managed connectors for SQL Server / Snowflake | minutes | `notebooks/01_ingestion/ingest_batch_lakeflow_connect.py` |
| **JDBC pull** | Legacy ERP, on-prem SQL Server / Oracle that Lakeflow Connect doesn't cover | minutes-hours | `notebooks/01_ingestion/ingest_batch_jdbc_sap.py` |
| **Scheduled Job** | Daily / hourly extracts where you control the source export | hours | `notebooks/01_ingestion/ingest_batch_scheduled.py` |
| **Lakeflow Declarative Pipelines (DLT)** | Wraps any of the above with quality expectations + lineage | matches source | `notebooks/05_orchestration/dlt_pipeline.py` |
| **Unstructured (images / PDFs / audio)** | Quality cameras, SOP docs, machine acoustic sensing | seconds-minutes | `notebooks/01_ingestion/ingest_unstructured_images.py` |

Full decision matrix with cost/latency/skill trade-offs in [`docs/ingestion-patterns.md`](docs/ingestion-patterns.md).

---

## 🧠 What makes this different from another medallion tutorial

- **Real OEE math**, not toy aggregations. Availability/Performance/Quality calculated against a `silver.shift_calendar` reference table with proper planned-downtime exclusion.
- **Every ingestion pattern is demonstrated** — copy whichever fits your environment.
- **Synthetic data generator** that mimics a real 3-line bottling plant — runs without buying a PLC. Includes realistic alarm codes, drift, breakdowns, and shift handoffs.
- **Genie space ships with a 20-question benchmark** + ground-truth SQL + an accuracy eval notebook. Most repos hand you the demo; this one hands you the *evaluation harness*.
- **Asset Bundle deploys the whole thing** with one command.

---

## 🎓 Who this is for

- **Data engineers** at a manufacturer who need a working reference, not a generic tutorial
- **Solutions architects / DSAs** scoping OEE projects who want a credible starting point
- **Plant managers / digital-transformation leads** who want to see what's possible in 60 seconds (open `docs/business-problem.md` and the Lakeview dashboard screenshots)
- **Databricks customer engineers** who need a vertical demo that isn't yet-another-financial-fraud-detection

---

## 🤝 Contributing

PRs welcome — especially for additional source-system adapters (Ignition, Wonderware, AVEVA PI, GE Proficy). See `CONTRIBUTING.md` (TBD).

## 📜 License

Apache 2.0 — see [`LICENSE`](LICENSE).
