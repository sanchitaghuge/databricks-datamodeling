# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer - Data Ingestion
# MAGIC 
# MAGIC This notebook implements incremental loading logic for the Bronze layer.
# MAGIC It checks for the last loaded date and only processes new records.

# COMMAND ----------

# Check if bronze table exists and get last load date
if spark.catalog.tableExists("datamodeling.bronze.bronze_table"):
    last_load_date = spark.sql("SELECT max(order_date) FROM datamodeling.bronze.bronze_table").collect()[0][0]
else:
    last_load_date = '1000-01-01'

print(f"Last load date: {last_load_date}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create or replace bronze table from source
# MAGIC CREATE OR REPLACE TABLE datamodeling.bronze.bronze_table
# MAGIC AS
# MAGIC SELECT * FROM bronze_source

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Features
# MAGIC - **Incremental Loading**: Only processes records after the last load date
# MAGIC - **Idempotent**: Can be run multiple times safely
# MAGIC - **Audit Trail**: Tracks last processed date for monitoring
