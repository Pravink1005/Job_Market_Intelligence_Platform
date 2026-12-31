# Databricks notebook source
catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

schema_name = spark.sql(
    "SELECT current_schema()"
).first()[0]

silver_transactions = spark.table(
    f"{catalog_name}.{schema_name}.silver_transactions"
)

target_table = f"{catalog_name}.{schema_name}.silver_transactions_incremental_demo"

silver_transactions.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(target_table)

print("Initial target table created!")

# COMMAND ----------

target_df = spark.table(target_table)

print("Initial target records:", target_df.count())

# COMMAND ----------

from pyspark.sql.functions import col, lit

# Simulate an update to an existing transaction
existing_update = (
    silver_transactions
    .orderBy("transaction_id")
    .limit(1)
    .withColumn("amount", col("amount") + 100)
)

# Simulate a completely new transaction
new_insert = (
    silver_transactions
    .orderBy("transaction_id")
    .limit(1)
    .withColumn("transaction_id", lit("TXN_INCREMENTAL_001"))
    .withColumn("amount", lit(7777.0))
)

# Combine both records into one incoming batch
incremental_batch = existing_update.unionByName(new_insert)

display(incremental_batch)

# COMMAND ----------

incremental_batch.createOrReplaceTempView(
    "incoming_transactions"
)

print("Incoming batch registered successfully!")

# COMMAND ----------

spark.sql(f"""
MERGE INTO {target_table} AS target
USING incoming_transactions AS source
ON target.transaction_id = source.transaction_id

WHEN MATCHED THEN
    UPDATE SET *

WHEN NOT MATCHED THEN
    INSERT *
""")

print("Incremental MERGE completed!")

# COMMAND ----------

updated_target = spark.table(target_table)

print("Records after MERGE:", updated_target.count())

display(
    updated_target.filter(
        col("transaction_id") == "TXN_INCREMENTAL_001"
    )
)

# COMMAND ----------

display(
    updated_target
    .orderBy("transaction_id")
    .limit(1)
)