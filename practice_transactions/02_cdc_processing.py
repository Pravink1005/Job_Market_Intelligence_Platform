# Databricks notebook source
from pyspark.sql.functions import col, lit, row_number
from pyspark.sql.window import Window

catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

schema_name = spark.sql(
    "SELECT current_schema()"
).first()[0]

target_table = (
    f"{catalog_name}.{schema_name}.silver_transactions_incremental_demo"
)

target_df = spark.table(target_table)

print("Current target records:", target_df.count())

# COMMAND ----------

record_window = Window.orderBy("transaction_id")

selected_records = (
    target_df
    .withColumn("record_number", row_number().over(record_window))
)

update_record = (
    selected_records
    .filter(col("record_number") == 1)
    .drop("record_number")
)

delete_record = (
    selected_records
    .filter(col("record_number") == 2)
    .drop("record_number")
)

# COMMAND ----------

update_event = (
    update_record
    .withColumn("amount", col("amount") + 500)
    .withColumn("cdc_operation", lit("UPDATE"))
    .withColumn("cdc_sequence", lit(1))
)

# COMMAND ----------

insert_event = (
    update_record
    .withColumn(
        "transaction_id",
        lit("TXN_CDC_INSERT_001")
    )
    .withColumn("amount", lit(15000.0))
    .withColumn("cdc_operation", lit("INSERT"))
    .withColumn("cdc_sequence", lit(2))
)

# COMMAND ----------

delete_event = (
    delete_record
    .withColumn("cdc_operation", lit("DELETE"))
    .withColumn("cdc_sequence", lit(3))
)

# COMMAND ----------

cdc_batch = (
    update_event
    .unionByName(insert_event)
    .unionByName(delete_event)
)

display(
    cdc_batch.select(
        "transaction_id",
        "amount",
        "cdc_operation",
        "cdc_sequence"
    )
)

# COMMAND ----------

cdc_batch.createOrReplaceTempView("cdc_incoming_events")

print("CDC events registered successfully!")

# COMMAND ----------

# Get the transaction table columns
transaction_columns = target_df.columns

# Generate column assignments
update_assignments = ", ".join(
    [f"target.`{c}` = source.`{c}`" for c in transaction_columns]
)

insert_columns = ", ".join(
    [f"`{c}`" for c in transaction_columns]
)

insert_values = ", ".join(
    [f"source.`{c}`" for c in transaction_columns]
)

merge_query = f"""
MERGE INTO {target_table} AS target

USING cdc_incoming_events AS source

ON target.transaction_id = source.transaction_id

WHEN MATCHED AND source.cdc_operation = 'DELETE'
THEN DELETE

WHEN MATCHED AND source.cdc_operation = 'UPDATE'
THEN UPDATE SET {update_assignments}

WHEN NOT MATCHED AND source.cdc_operation = 'INSERT'
THEN INSERT ({insert_columns})
VALUES ({insert_values})
"""

spark.sql(merge_query)

print("CDC processing completed successfully!")

# COMMAND ----------

final_target = spark.table(target_table)

print("Final record count:", final_target.count())

# COMMAND ----------

display(
    final_target.filter(
        col("transaction_id") == "TXN_CDC_INSERT_001"
    )
)

# COMMAND ----------

deleted_id = delete_record.select("transaction_id").first()[0]

print(
    "Deleted transaction remaining:",
    final_target.filter(
        col("transaction_id") == deleted_id
    ).count()
)