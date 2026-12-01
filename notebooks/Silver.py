# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Data Cleaning and Enrichment
# MAGIC 
# MAGIC This notebook transforms Bronze layer data into cleaned, standardized Silver layer data.
# MAGIC 
# MAGIC ## Transformations Applied
# MAGIC - Standardize customer names (uppercase)
# MAGIC - Add processing timestamp
# MAGIC - Data quality validations
# MAGIC - Remove duplicates

# COMMAND ----------

from pyspark.sql.functions import upper, current_date, col, trim, regexp_replace

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Bronze Layer

# COMMAND ----------

# Read bronze table
bronze_df = spark.table("datamodeling.bronze.bronze_table")

print(f"Bronze records: {bronze_df.count()}")
bronze_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Checks

# COMMAND ----------

# Check for null values in critical columns
from pyspark.sql.functions import col, sum as _sum, when

null_counts = bronze_df.select([
    _sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) 
    for c in bronze_df.columns
])

print("Null value counts:")
null_counts.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Transformations

# COMMAND ----------

# Transform bronze to silver
silver_df = bronze_df \
    .withColumn("Customer_Name_Upper", upper(trim(col("customer_name")))) \
    .withColumn("customer_email", trim(col("customer_email"))) \
    .withColumn("processDate", current_date()) \
    .filter(col("order_id").isNotNull()) \
    .filter(col("customer_id").isNotNull()) \
    .filter(col("product_id").isNotNull())

print(f"Silver records after cleaning: {silver_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Silver Layer

# COMMAND ----------

# Write to silver table
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("datamodeling.silver.silver_table")

print("Silver table created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Summary statistics
# MAGIC SELECT 
#   COUNT(*) as total_records,
#   COUNT(DISTINCT customer_id) as unique_customers,
#   COUNT(DISTINCT product_id) as unique_products,
#   COUNT(DISTINCT country) as unique_countries,
#   MIN(order_date) as earliest_order,
#   MAX(order_date) as latest_order
# MAGIC FROM datamodeling.silver.silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check for duplicates
# MAGIC SELECT 
#   order_id,
#   COUNT(*) as count
# MAGIC FROM datamodeling.silver.silver_table
# MAGIC GROUP BY order_id
# MAGIC HAVING COUNT(*) > 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample records
# MAGIC SELECT * FROM datamodeling.silver.silver_table LIMIT 10
