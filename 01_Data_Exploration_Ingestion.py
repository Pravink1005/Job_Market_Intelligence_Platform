# Databricks notebook source
print("Job Market Intelligence Platform")
print("--------------------------------")

print("Spark Version:", spark.version)

print("Project Status: Started")
print("Environment: Databricks")
print("Language: PySpark")

# COMMAND ----------

import requests

# COMMAND ----------

SUPABASE_URL = dbutils.secrets.get(
    scope="job-market",
    key="SUPABASE_URL"
)

SUPABASE_KEY = dbutils.secrets.get(
    scope="job-market",
    key="NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY"
)

print("Supabase credentials loaded successfully")

# COMMAND ----------

endpoint = f"{SUPABASE_URL.rstrip('/')}/rest/v1/jobs"

headers = {
    "apikey": SUPABASE_KEY,
    "Accept": "application/json"
}

all_records = []
page_size = 1000
offset = 0

while True:

    response = requests.get(
        endpoint,
        headers={
            **headers,
            "Range": f"{offset}-{offset + page_size - 1}"
        },
        params={"select": "*", "order": "job_id"},
        timeout=60
    )

    response.raise_for_status()

    records = response.json()

    if not records:
        break

    all_records.extend(records)

    print("Records collected:", len(all_records))

    if len(records) < page_size:
        break

    offset += page_size

print("Total job records:", len(all_records))

# COMMAND ----------

if not all_records:
    raise ValueError("No job records found. Check your table and RLS permissions.")

import json
from pyspark.sql.types import StructType, StructField, StringType

def to_text(value):
    if value is None:
        return None
    if isinstance(value, list):
        return ", ".join(map(str, value))
    if isinstance(value, dict):
        return json.dumps(value)
    return str(value)

# Bronze keeps raw values as text; types are applied in Silver
columns = sorted({key for record in all_records for key in record})
schema = StructType([StructField(c, StringType(), True) for c in columns])
jobs_df = spark.createDataFrame(
    [tuple(to_text(r.get(c)) for c in columns) for r in all_records], schema)

display(jobs_df)

# COMMAND ----------

print("Total Records:", jobs_df.count())

print("Total Columns:", len(jobs_df.columns))

jobs_df.printSchema()
