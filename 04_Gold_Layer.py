# Databricks notebook source
from pyspark.sql import functions as F

silver_df = spark.table("silver_jobs")

def save_gold(df, name):
    (df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable(name))
    print(name, spark.table(name).count())

def count_by(*columns):
    return (silver_df.filter(F.col(columns[0]).isNotNull())
        .groupBy(*columns).agg(F.count("*").alias("total_jobs")))

# COMMAND ----------

save_gold(count_by("company"), "gold_jobs_by_company")
save_gold(count_by("city", "state", "country"), "gold_jobs_by_city")
save_gold(count_by("source"), "gold_jobs_by_source")

# COMMAND ----------

skills = (silver_df.filter(F.col("skills").isNotNull())
    .select("job_key", F.explode(F.split("skills", ",")).alias("skill"))
    .withColumn("skill", F.lower(F.trim("skill")))
    .filter("skill <> ''")
    .dropDuplicates(["job_key", "skill"])
    .groupBy("skill").agg(F.count("*").alias("job_count")))
save_gold(skills, "gold_skill_demand")

# COMMAND ----------

years = F.col("min_experience_years")
experience = (silver_df.withColumn("experience_category",
        F.when(years.isNull(), "Not Specified")
         .when(years < 1, "Fresher (under 1 year)")
         .when(years <= 2, "1-2 Years")
         .when(years <= 5, "Over 2 to 5 Years")
         .when(years <= 10, "Over 5 to 10 Years")
         .otherwise("Over 10 Years"))
    .groupBy("experience_category").agg(F.count("*").alias("total_jobs")))
save_gold(experience, "gold_experience_distribution")
