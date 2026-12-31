# Databricks notebook source
# MAGIC %run ./00_Common

# COMMAND ----------

bronze_df = spark.table("bronze_jobs")
merge_jobs(clean_jobs(bronze_df), "silver_jobs")

print("Bronze records:", bronze_df.count())
print("Silver records:", spark.table("silver_jobs").count())
display(spark.table("silver_jobs").limit(10))
