# Databricks notebook source
from pyspark.sql import functions as F

df = spark.table("silver_jobs")

def rows(condition):
    return F.count(F.when(condition, 1))

low, high = F.col("min_experience_years"), F.col("max_experience_years")

report = df.select(
    F.count("*").alias("total_records"),
    rows(F.col("job_key").isNull()).alias("missing_job_key"),
    rows(F.col("job_id").isNull()).alias("missing_job_id"),
    rows(F.col("title").isNull()).alias("missing_title"),
    rows(F.col("company").isNull()).alias("missing_company"),
    rows(F.col("skills").isNull()).alias("missing_skills"),
    rows(F.col("link").isNull()).alias("missing_link"),
    rows(~F.col("link").rlike("^https?://")).alias("invalid_url"),
    rows((low < 0) | (high < 0)).alias("negative_experience"),
    rows(low > high).alias("invalid_experience_range"))
display(report)

# COMMAND ----------

# Stop the pipeline on critical problems; the other counts are warnings
result = report.first()
duplicates = df.groupBy("job_key").count().filter("count > 1").count()

assert result["total_records"] > 0, "Silver table is empty"
assert result["missing_job_key"] == 0, "Jobs without a key found"
assert duplicates == 0, f"{duplicates} duplicate job keys found"
print("Critical quality checks passed")
