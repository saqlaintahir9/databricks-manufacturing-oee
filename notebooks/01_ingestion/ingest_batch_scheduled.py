# Databricks notebook source
# MAGIC %md
# MAGIC # Scheduled Job — anything that doesn't fit another pattern
# MAGIC
# MAGIC Use for REST API pulls, one-off backfills, or fully custom logic.
# MAGIC Schedule via Databricks Jobs (cron or trigger).

# COMMAND ----------

# Example: pull weather data hourly (relevant for energy-intensive plants —
# correlates with HVAC load, condensation issues, scrap rates).

import requests
import json
from datetime import datetime, timezone
from pyspark.sql import functions as F

CATALOG = "manufacturing_oee"
SCHEMA = "demo_bronze"
TABLE = f"{CATALOG}.{SCHEMA}.weather_observations"

# Use a free weather API for the demo; replace with your provider.
LAT, LON = 40.7128, -74.0060   # NYC
URL = f"https://api.open-meteo.com/v1/forecast?latitude={LAT}&longitude={LON}&current=temperature_2m,relative_humidity_2m,wind_speed_10m"

resp = requests.get(URL, timeout=10)
resp.raise_for_status()
data = resp.json()
current = data.get("current", {})

row = {
    "observed_at": datetime.now(timezone.utc),
    "latitude": LAT,
    "longitude": LON,
    "temperature_c": current.get("temperature_2m"),
    "relative_humidity_pct": current.get("relative_humidity_2m"),
    "wind_speed_kmh": current.get("wind_speed_10m"),
}

df = spark.createDataFrame([row])
df.write.format("delta").mode("append").saveAsTable(TABLE)
print(f"Wrote 1 weather observation to {TABLE}")
