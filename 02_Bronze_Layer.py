# Databricks notebook source
# MAGIC %run ./01_Data_Exploration_Ingestion

# COMMAND ----------

from pyspark.sql import functions as F

bronze_df = (jobs_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
    .withColumn("_source_system", F.lit("Supabase"))
    .withColumn("_source_table", F.lit("public.jobs")))

# Bronze holds the latest raw snapshot of the source table
(bronze_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("bronze_jobs"))

print("Bronze records:", spark.table("bronze_jobs").count())
