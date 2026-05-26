# Databricks notebook source
# MAGIC %md
# MAGIC # Genie accuracy eval — run the 20-question benchmark
# MAGIC
# MAGIC Iterates over `benchmark_questions.csv`, runs each question through the
# MAGIC Genie space, and reports:
# MAGIC * Did Genie hit the expected table(s)?
# MAGIC * Did it return a non-empty result?
# MAGIC * Reviewer (human) accuracy flag (you tag yes/no in the output table)
# MAGIC
# MAGIC Use this BEFORE you ship any Genie space change. The headline number
# MAGIC ("X out of 20 correct") is what convinces a plant manager that NL→SQL
# MAGIC is real.

# COMMAND ----------

dbutils.widgets.text("catalog", "manufacturing_oee", "Catalog")
dbutils.widgets.text("schema", "demo_gold", "Schema (for the eval-results table)")
dbutils.widgets.text("genie_space_id", "", "Genie Space ID (paste from Genie UI URL)")
dbutils.widgets.text(
    "benchmark_csv_path",
    "/Workspace/Repos/.../notebooks/04_genie/benchmark_questions.csv",
    "Path to benchmark_questions.csv",
)
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SPACE_ID = dbutils.widgets.get("genie_space_id")
CSV_PATH = dbutils.widgets.get("benchmark_csv_path")

if not SPACE_ID:
    dbutils.notebook.exit("Paste a Genie Space ID into the widget to run the eval.")

# COMMAND ----------

import json
import time
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
questions = (
    spark.read.option("header", "true").csv(CSV_PATH)
    .collect()
)

results = []
for q in questions:
    try:
        conv = w.genie.start_conversation_and_wait(space_id=SPACE_ID, content=q["question"])
        sql_used = None
        result_rows = 0
        if conv.attachments:
            for att in conv.attachments:
                if att.query and att.query.query:
                    sql_used = att.query.query
                    if att.query.result_id:
                        rdf = w.genie.get_message_query_result(
                            space_id=SPACE_ID,
                            conversation_id=conv.conversation_id,
                            message_id=conv.id,
                        )
                        if rdf and rdf.statement_response:
                            result_rows = (rdf.statement_response.result.row_count
                                           if rdf.statement_response.result else 0)
        hit_expected = bool(sql_used and any(t.strip() in sql_used.lower()
                                             for t in q["expected_table"].split(",")))
        results.append({
            "question_id": q["question_id"],
            "question": q["question"],
            "expected_table": q["expected_table"],
            "difficulty": q["difficulty"],
            "sql_used": sql_used,
            "result_rows": result_rows,
            "hit_expected_table": hit_expected,
            "answered": sql_used is not None,
        })
    except Exception as e:
        results.append({
            "question_id": q["question_id"], "question": q["question"],
            "expected_table": q["expected_table"], "difficulty": q["difficulty"],
            "sql_used": None, "result_rows": 0,
            "hit_expected_table": False, "answered": False,
            "error": str(e),
        })

df = spark.createDataFrame(results)
(
    df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.genie_benchmark_results")
)

answered = sum(1 for r in results if r["answered"])
hit = sum(1 for r in results if r["hit_expected_table"])
print(f"Answered: {answered}/{len(results)}")
print(f"Hit expected table: {hit}/{len(results)}")
print(f"\nWrote results → {CATALOG}.{SCHEMA}.genie_benchmark_results")
print(f"Review each row + tag the 'reviewer_correct' column manually for full accuracy.")
display(df)
