# Databricks notebook source
# MAGIC %run ./00_Common

# COMMAND ----------

# Test the MERGE on a separate table so real data is never touched
from pyspark.sql import functions as F

TEST_TABLE = "silver_jobs_merge_test"
spark.sql(f"DROP TABLE IF EXISTS {TEST_TABLE}")

columns = ["job_id", "link", "title", "min_experience_years", "max_experience_years", "collected_at"]

def batch(records):
    schema = ", ".join(f"{c} string" for c in columns)
    df = spark.createDataFrame(records, schema).withColumn("_ingested_at", F.current_timestamp())
    return clean_jobs(df)

first = [("1", "https://example.com/1", "Data Engineer", "1", "2.5", "2026-12-01 10:00:00")]
second = [("1", "https://example.com/1", "Senior Data Engineer", "3", "5", "2026-12-02 10:00:00"),
          ("2", "https://example.com/2", "Data Analyst", "Not Specified", None, "2026-12-02 10:00:00")]

merge_jobs(batch(first), TEST_TABLE)
merge_jobs(batch(second), TEST_TABLE)
merge_jobs(batch(second), TEST_TABLE)  # rerun must not add rows
merge_jobs(batch(first), TEST_TABLE)   # older data must not overwrite newer data

result = {r["job_id"]: r["title"] for r in spark.table(TEST_TABLE).collect()}
assert result == {"1": "Senior Data Engineer", "2": "Data Analyst"}, result
assert spark.table(TEST_TABLE).count() == 2
print("Incremental MERGE test passed")

spark.sql(f"DROP TABLE {TEST_TABLE}")
