# Genie space design

## Tables to include

| Table | Purpose | Sample question it enables |
|---|---|---|
| `gold.oee_by_shift` | OEE A/P/Q breakdown per shift | "What was Line 1's OEE yesterday?" |
| `gold.downtime_pareto` | Top causes of unplanned downtime | "Top 5 reasons Line 2 went down last week?" |
| `gold.first_pass_yield` | Quality KPI | "What's the FPY trend for Line 3 this month?" |
| `silver.downtime_incidents` | Detail-level events | "Average duration of A001 incidents?" |
| `silver.equipment_events` | Per-second state (use sparingly — large) | Cross-correlation queries |
| `silver.shifts` | Shift calendar | Implicit join (not user-facing) |

## Instructions to add to the Genie space

```
You are answering questions about a manufacturing plant's Overall Equipment
Effectiveness (OEE). OEE = Availability × Performance × Quality, all between
0 and 1. World-class is 0.85+.

Key conventions:
- Availability uses Planned Production Time (PPT), which is total time MINUS
  planned downtime. Planned downtime has classification = 'planned' in
  silver.downtime_incidents.
- Ideal cycle time is per line and is stored in gold.oee_by_shift.ideal_cycle_s.
- "Yesterday" means the most recent complete day in the data.
- "Last week" means the trailing 7 days from today, NOT calendar week.
- When asked about a specific line, filter by line_id (line-1 / line-2 / line-3).
- Alarm codes A010 is the only PLANNED downtime; all other A### codes are unplanned.

When asked for trends, return a small table (date + metric) suitable for
charting; do not summarize numerically when a trend is requested.
```

## Sample certified queries (add via Genie UI)

```sql
-- Yesterday's OEE per line
SELECT line_id, oee, availability, performance, quality
FROM gold.oee_by_shift
WHERE shift_date = current_date() - INTERVAL 1 DAY
ORDER BY line_id, shift_id;
```

```sql
-- Top 5 unplanned downtime causes last week
SELECT alarm_code, description, SUM(total_downtime_s)/60 AS minutes
FROM gold.downtime_pareto
WHERE shift_date >= current_date() - INTERVAL 7 DAYS
GROUP BY alarm_code, description
ORDER BY minutes DESC
LIMIT 5;
```

## Benchmark + eval

See `notebooks/04_genie/benchmark_questions.csv` (20 questions) and
`eval_genie_accuracy.py` (runs them all + writes results to Delta).
