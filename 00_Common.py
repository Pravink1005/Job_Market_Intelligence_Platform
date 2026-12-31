# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

MISSING = ["", "not specified", "not available", "n/a", "unknown", "nan", "none", "null"]
TEXT_COLUMNS = ["job_id", "source", "title", "company", "city", "state", "country", "skills",
                "degree_required", "specialization_required", "link", "full_description"]
NUMBER_COLUMNS = ["min_experience_years", "max_experience_years"]
TIME_COLUMNS = ["collected_at", "created_at", "updated_at"]

# COMMAND ----------

def clean_jobs(df):
    """Clean Bronze records and keep the latest record for each job."""
    for c in [c for c in TEXT_COLUMNS + NUMBER_COLUMNS + TIME_COLUMNS if c in df.columns]:
        text = F.trim(F.col(c).cast("string"))
        df = df.withColumn(c, F.when(F.lower(text).isin(MISSING), F.lit(None)).otherwise(text))
    for c in NUMBER_COLUMNS:
        df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS DOUBLE)"))
    for c in [c for c in TIME_COLUMNS if c in df.columns]:
        df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS TIMESTAMP)"))

    # A job is identified by its link, or by job_id when the link is missing
    df = df.withColumn("job_key", F.coalesce("link", "job_id")).filter(F.col("job_key").isNotNull())

    latest = Window.partitionBy("job_key").orderBy(
        F.col("collected_at").desc_nulls_last(),
        F.col("_ingested_at").desc(),
        F.col("job_id").desc_nulls_last())
    df = df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")

    # The hash shows whether the job content changed
    business = sorted(c for c in df.columns if not c.startswith("_"))
    return df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*business)), 256))

# COMMAND ----------

def merge_jobs(source_df, target_table):
    """Insert new jobs and update changed ones. Safe to rerun."""
    from delta.tables import DeltaTable

    exists = spark.catalog.tableExists(target_table)
    if not exists or "_row_hash" not in spark.table(target_table).columns:
        # First load, or a table created by the older version of this project
        (source_df.write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true").saveAsTable(target_table))
        return

    (DeltaTable.forName(spark, target_table).alias("t")
        .merge(source_df.alias("s"), "t.job_key = s.job_key")
        .whenMatchedUpdateAll(condition=
            "t._row_hash <> s._row_hash AND "
            "(t.collected_at IS NULL OR s.collected_at >= t.collected_at)")
        .whenNotMatchedInsertAll()
        .execute())
