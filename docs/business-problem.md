# The business problem this repo solves

## TL;DR

Every plant on earth tracks **Overall Equipment Effectiveness (OEE)** — and almost none of them do it well. The math is simple. The pipeline is the hard part. This repo gives you a working pipeline.

---

## 1. What OEE is

OEE = **Availability × Performance × Quality**, expressed as a single % between 0 and 100.

| Component | Formula | Meaning |
|---|---|---|
| Availability | `Run Time / Planned Production Time` | Is the line *running* when it's supposed to be? |
| Performance | `(Ideal Cycle Time × Total Count) / Run Time` | Is it running *fast enough*? |
| Quality | `Good Count / Total Count` | Are the units it produces *good*? |

**OEE = A × P × Q.** A perfect line — never stops, runs at full speed, zero scrap — scores 100%. Anything below that has measurable waste.

### Industry benchmarks

| Level | OEE % | Reality check |
|---|---|---|
| World-class | **85%+** | Very few lines hit this consistently |
| Typical | 60% | The honest median for most discrete manufacturing |
| Low-performing | <40% | Common in legacy plants without active OEE tracking |

---

## 2. Why a 5-point improvement is a million-dollar conversation

Take a single production line that does $50M of revenue/year at 60% OEE.

- Moving OEE from **60% → 65%** is an **8.3% capacity gain** on the same physical asset.
- 8.3% of $50M ≈ **$4.15M of additional throughput value** before any new capex.
- After contribution-margin haircut (say 60%): **~$2.5M/yr recovered margin**.

**Multiply across a plant with 10 lines and the OEE program is a $25M/year capital allocation conversation.** This is why every CFO at every manufacturer asks "what's our OEE this month?" and gets a slightly different answer from each plant.

---

## 3. The pain today (the gap this repo fills)

Most manufacturers have *some* OEE tracking. It usually looks like this:

| Where it lives | Refresh | Who can read it | Who can ask questions |
|---|---|---|---|
| Excel spreadsheet | Weekly | One analyst | One analyst |
| MES export → BI dashboard | Daily | Plant managers | Anyone — but only the questions the dashboard was designed for |
| SCADA HMI | Real-time per machine | Operator at the panel | Operator at the panel |
| Quarterly board deck | Quarterly | C-suite | Nobody |

**The gaps:**

1. **Latency** — the dashboard shows yesterday's number, so root-cause investigation is always retrospective. By the time you see the OEE dip, the shift is over and nobody remembers what happened.
2. **Rigidity** — dashboards answer the questions they were designed for. The actual question a supervisor asks is novel ("did the Tuesday morning crew run Bro_smb at lower speed because of the new SKU?") and dashboards can't.
3. **Inconsistency** — Plant A defines "planned downtime" one way, Plant B another. The corporate roll-up is meaningless.
4. **No traceability** — when a number looks wrong, nobody can trace it back to a specific PLC event.

---

## 4. What "fixing it" looks like

A modern Lakehouse-based OEE pipeline solves all four gaps:

| Gap | Lakehouse solution |
|---|---|
| Latency | Streaming ingestion (Zerobus / Auto Loader) → continuous Bronze→Silver→Gold; OEE updates in the same shift |
| Rigidity | **Genie space on top of Gold** — supervisors ask in plain English, get SQL-derived answers with the query they can verify |
| Inconsistency | One canonical reference data set (`shift_calendar`, `downtime_codes`) shared across plants |
| Traceability | Append-only Bronze + Delta `_metadata.file_path` + time-travel — every Gold row traces back to specific Bronze events |

This is the design this repo demonstrates end-to-end.

---

## 5. Persona stories

### Sara — Production Supervisor, Line 3

> *"My morning crew finished a shift with 64% OEE. The dashboard told me that. It didn't tell me the line ran at -7% performance from 03:14 to 04:12 because the filler motor was drawing 18% above baseline. The Lakehouse pipeline + Genie did — I asked 'what happened to Line 3 between 3am and 5am?' and got the answer, the SQL, and a link to the source events. I cleared the maintenance ticket before the next shift."*

### Marcus — Plant Manager

> *"I used to wait until Tuesday morning to see last week's OEE. Now my Monday 7am has the weekend numbers on it. When the number's bad I have the root cause by 7:15 instead of 4pm Tuesday."*

### Dani — Continuous Improvement Engineer

> *"I'm trying to figure out if the new conveyor speed setting on Line 2 actually reduced scrap. With the Genie space I asked 'compare first-pass-yield on Line 2 before and after May 15 by shift,' got a clean answer with the SQL, and pasted it into my Kaizen report. Used to take me half a day."*

### Maya — CFO

> *"OEE is on the board deck because it's the easiest single number to defend a capacity investment against. I need it consistent across 12 plants and I need it to be traceable to source data when auditors ask. Lakehouse gives me both."*

---

## 6. Why Databricks specifically

You could build this on any data platform. Databricks earns the implementation when:

1. **Mixed ingestion modes** — your PLCs stream, your MES sends files, your ERP is SQL Server, your inspection cameras drop images. One platform handles all of them with consistent governance.
2. **Genie / NL→SQL is real** — the platform's NL-to-SQL is good enough that production-floor users actually use it, not just data analysts.
3. **Unity Catalog governance** — single permissions model across plants, lineage end-to-end (Bronze event → Gold KPI), and audit-grade history for SOX / FDA Part 11 in regulated manufacturing.
4. **Asset Bundles** — every plant deploys the same pipeline with one command; no per-plant snowflakes.
5. **Cost predictability via system tables** — every plant manager can see what their data spend is buying in DBUs/$.

---

## 7. What success looks like at 90 days

If you implement this reference at a real plant, by day 90 you should have:

- [ ] Real-time OEE updating within 30 seconds of each cycle
- [ ] Genie space scoring **≥ 80% accuracy** on the 20-question benchmark in `notebooks/04_genie/benchmark_questions.csv`
- [ ] At least one **closed-loop intervention** — a real incident where the pipeline + Genie surfaced a problem that got fixed inside the shift it occurred
- [ ] **One defended OEE number** that the corporate CFO accepts as the canonical metric for that plant

That's the bar. Everything else is incremental.
