# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_jobs, COUNT(DISTINCT company) AS total_companies FROM silver_jobs

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT company, total_jobs FROM gold_jobs_by_company ORDER BY total_jobs DESC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city, state, total_jobs FROM gold_jobs_by_city ORDER BY total_jobs DESC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT skill, job_count FROM gold_skill_demand ORDER BY job_count DESC LIMIT 15

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT source, total_jobs FROM gold_jobs_by_source ORDER BY total_jobs DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT experience_category, total_jobs FROM gold_experience_distribution ORDER BY total_jobs DESC
