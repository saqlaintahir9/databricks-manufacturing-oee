# Ingestion notebooks — pick the pattern that matches your source

Each notebook in this folder demonstrates **one ingestion pattern** writing into the same `bronze.*` tables. Use whichever fits your plant. See [`../../docs/ingestion-patterns.md`](../../docs/ingestion-patterns.md) for the full decision matrix.

| File | Pattern | Source archetype | Runnable in this repo? |
|---|---|---|---|
| `ingest_streaming_zerobus.py` | Zerobus | Kafka-compatible event stream | Stub — wire to your Zerobus topic |
| `ingest_streaming_autoloader.py` | Auto Loader | Files dropping to a Volume | ✅ Yes (paired with `opcua_simulator.py --emit-to volume`) |
| `ingest_iot_mqtt.py` | MQTT bridge | OPC-UA / Modbus PLCs | Stub — pattern + config recipe |
| `ingest_batch_lakeflow_connect.py` | Lakeflow Connect | SaaS / SQL Server | Stub — config recipe |
| `ingest_batch_jdbc_sap.py` | JDBC pull | Legacy on-prem DB | Stub — copyable JDBC pattern |
| `ingest_batch_replication_flows.py` | SAP Replication Flows | SAP S/4 / ECC | Stub — config recipe |
| `ingest_batch_scheduled.py` | Scheduled Job | Anything | ✅ Yes |
| `ingest_unstructured_images.py` | Auto Loader (binaryFile) | Inspection cameras, PDFs | ✅ Yes (paired with `inspection_image_generator.py`) |

## Quick start

The simplest end-to-end loop:

```bash
# Terminal 1 — generate PLC JSONL into a Volume
python data_generator/opcua_simulator.py --emit-to volume \
    --volume /Volumes/manufacturing_oee/demo_bronze/inbound/plc/ \
    --speed 2880x --duration 1d

# Terminal 2 — in Databricks, run notebooks/01_ingestion/ingest_streaming_autoloader.py
# as a streaming job. Bronze table fills in real time.
```
