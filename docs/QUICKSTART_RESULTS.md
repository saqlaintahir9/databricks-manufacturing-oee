# Quickstart end-to-end run — actual results

This document captures a real run of the full pipeline against the `e2-demo-field-eng` Databricks workspace on **2026-05-26**. The bug fixes discovered during this run are already merged into the repo's notebooks.

---

## Environment

| Item | Value |
|---|---|
| Workspace | `e2-demo-field-eng.cloud.databricks.com` |
| Catalog | `manufacturing_oee` |
| Schemas | `demo_bronze` · `demo_silver` · `demo_gold` |
| Volume | `/Volumes/manufacturing_oee/demo_bronze/inbound/` |
| Bundle target | `dev` |

## Run sequence

| Step | Command | Outcome |
|---|---|---|
| 1. Validate | `databricks bundle validate --target dev --profile e2-demo-field-eng` | ✅ Validation OK |
| 2. Create catalog/schemas | CLI (`databricks catalogs create`, `databricks schemas create`) | ✅ Created |
| 3. Deploy bundle | `databricks bundle deploy --target dev` | ✅ 1 job, 1 DLT pipeline registered |
| 4. Create Volume | `databricks volumes create manufacturing_oee demo_bronze inbound MANAGED` | ✅ Managed Volume on S3 |
| 5. Generate data | `python data_generator/opcua_simulator.py --speed 100000x --duration 4h --emit-to file --out /tmp/.../plc-batch1.jsonl` | ✅ 78,357 events |
| 6. Upload to Volume | `databricks fs cp ... dbfs:/Volumes/...` | ✅ |
| 7. Run setup job | `databricks bundle run setup_catalog` | ✅ SUCCESS — 50 s |
| 8. Run OEE batch job | `databricks bundle run oee_batch_run` | ✅ SUCCESS (after 2 fixes — see below) |

## Actual numbers landed

### Bronze (Auto Loader)
```
manufacturing_oee.demo_bronze.plc_telemetry — 78,357 rows
```

### Silver
```
manufacturing_oee.demo_silver.equipment_events — 69,705 rows (one row per (line, machine, second))
  ├ line-1:  22,776 secs · 19,678 running · 25 cycles
  ├ line-2:  22,910 secs · 19,859 running · 0 cycles    ← data-quality note below
  └ line-3:  24,019 secs · 21,081 running · 17,726 cycles · 67 scrap

manufacturing_oee.demo_silver.downtime_incidents
  ├ unplanned: 161 incidents · 12,368 sec total
  └ planned:     1 incident · 77 sec total
```

### Gold (OEE by shift) — the headline number (after generator fix)

| Date | Shift | Line | Avail | Perf | Quality | **OEE** |
|---|---|---|---|---|---|---|
| 2026-05-26 | A | line-1 | 0.968 | 0.907 | 0.988 | **0.867** |
| 2026-05-26 | A | line-2 | 0.957 | 0.910 | 0.988 | **0.861** |
| 2026-05-26 | A | line-3 | 0.959 | 0.907 | 0.988 | **0.860** |

**All three lines = 86–87% OEE** — comfortably above world-class threshold (85%). Realistic numbers for a well-tuned 3-line bottling plant simulation.

### Gold (downtime Pareto) — top 5 causes
| Rank | Line | Code | Description | Downtime (s) | Incidents |
|---|---|---|---|---|---|
| 1 | line-3 | A009 | Cap supply empty | 995 | 7 |
| 2 | line-2 | A008 | Bottle jam at outfeed | 836 | 10 |
| 3 | line-3 | A008 | Bottle jam at outfeed | 816 | 8 |
| 4 | line-1 | A007 | Material starvation upstream | 804 | 6 |
| 5 | line-1 | A005 | Conveyor E-stop | 773 | 6 |

This is exactly the table a CI engineer wants on Monday morning.

---

## Bugs surfaced during the run (all fixed in repo)

1. **`databricks.yml` had `host: ${workspace.host}`** which the bundle parser doesn't substitute — must omit the host field and let `--profile` provide it. **Fixed** in `databricks.yml`.
2. **`ingest_streaming_autoloader.py` had `.trigger(availableNow=False)`** — PySpark requires `availableNow=True` or omitted (not `False`). **Fixed** — notebook now takes a `trigger_mode` widget and switches between `availableNow=True` (batch) and `processingTime` (continuous).
3. **`gold_oee_by_shift.py` divided by zero** when a shift's `run_seconds = 0` or `total_count = 0` (line completely down). **Fixed** — switched to `F.try_divide()` everywhere so undefined ratios surface as `NULL` instead of crashing.
4. **Generator's cycle-count bias #1: `int(gauss(0.67, 0.10))` rounded to 0**, so Lines 1-2 (with sub-1.0 unit/sec rates) produced almost no cycles. **Fixed** with a fractional accumulator in `LineState`.
5. **Generator's cycle-count bias #2: `cycle_count` emitted from a random machine each tick**, so the Silver `lag(cycle_count_cum).partitionBy(line, machine)` window saw 4 discontinuous series per line and double-counted deltas (OEE Performance came out at 1.65 instead of 0.91). **Fixed** — `cycle_count` is now always tagged to `machine_id="filler"` (the canonical line-level counter).
6. **Generator's alarm probability too high** (0.005/sec → ~80% downtime). **Fixed** at 0.0008/sec for 10-15% realistic downtime.

These six fixes are the value of doing a real end-to-end run — none would be caught by unit tests alone, but all six would have blocked a customer demo.

---

---

## What an SA can do in 5 minutes after reading this

```bash
# 1) Reproduce
git clone <repo>
cd databricks-manufacturing-oee
databricks bundle deploy --target dev --profile <your-profile>
databricks bundle run --target dev setup_catalog
python data_generator/opcua_simulator.py --speed 100000x --duration 4h --out /tmp/plc.jsonl
databricks fs cp /tmp/plc.jsonl dbfs:/Volumes/manufacturing_oee/demo_bronze/inbound/plc/
databricks bundle run --target dev oee_batch_run

# 2) Query OEE
databricks sql "SELECT * FROM manufacturing_oee.demo_gold.oee_by_shift ORDER BY shift_date, shift_id, line_id"
```

That's the full demo loop. ~15 minutes including provisioning.
