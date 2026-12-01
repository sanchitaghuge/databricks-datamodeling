# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - SCD Type 2 Implementation
# MAGIC 
# MAGIC This notebook implements **Slowly Changing Dimension Type 2** for tracking historical changes.
# MAGIC 
# MAGIC ## SCD Type 2 Features
# MAGIC - Tracks historical changes over time
# MAGIC - Maintains multiple versions of dimension records
# MAGIC - Uses effective dates to track validity periods
# MAGIC - Includes current flag for active records
# MAGIC 
# MAGIC ## Columns Added
# MAGIC - `effective_start_date` - When this version became active
# MAGIC - `effective_end_date` - When this version expired (NULL for current)
# MAGIC - `is_current` - Flag indicating current version (1=current, 0=historical)
# MAGIC - `version` - Version number for tracking changes

# COMMAND ----------

from pyspark.sql.functions import col, current_date, lit, row_number, max as _max
from pyspark.sql.window import Window
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create SCD Type 2 Dimension: DimCustomers_SCD2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create SCD2 Customer Dimension with history tracking
# MAGIC CREATE TABLE IF NOT EXISTS datamodeling.gold.DimCustomers_SCD2 (
#   DimCustomerKey INT,
#   customer_id INT,
#   customer_name VARCHAR(100),
#   customer_email VARCHAR(100),
#   Customer_Name_Upper STRING,
#   effective_start_date DATE,
#   effective_end_date DATE,
#   is_current INT,
#   version INT
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initial Load - Create First Version

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Initial load: Insert all customers as version 1
# MAGIC MERGE INTO datamodeling.gold.DimCustomers_SCD2 AS target
# MAGIC USING (
#   SELECT 
#     row_number() OVER (ORDER BY customer_id) as DimCustomerKey,
#     customer_id,
#     customer_name,
#     customer_email,
#     Customer_Name_Upper,
#     CURRENT_DATE() as effective_start_date,
#     CAST(NULL AS DATE) as effective_end_date,
#     1 as is_current,
#     1 as version
#   FROM (
#     SELECT DISTINCT
#       customer_id,
#       customer_name,
#       customer_email,
#       Customer_Name_Upper
#     FROM datamodeling.silver.silver_table
#   )
# MAGIC ) AS source
# MAGIC ON target.customer_id = source.customer_id AND target.is_current = 1
# MAGIC WHEN NOT MATCHED THEN
#   INSERT *

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 Merge Logic
# MAGIC 
# MAGIC This handles updates by:
# MAGIC 1. Expiring old records (set `effective_end_date`, `is_current=0`)
# MAGIC 2. Inserting new versions with incremented version number

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD2 Update: Handle changes in customer data
# MAGIC MERGE INTO datamodeling.gold.DimCustomers_SCD2 AS target
# MAGIC USING (
#   SELECT 
#     customer_id,
#     customer_name,
#     customer_email,
#     Customer_Name_Upper
#   FROM (
#     SELECT DISTINCT
#       customer_id,
#       customer_name,
#       customer_email,
#       Customer_Name_Upper
#     FROM datamodeling.silver.silver_table
#   )
# MAGIC ) AS source
# MAGIC ON target.customer_id = source.customer_id 
#    AND target.is_current = 1
#    AND (
#      target.customer_name != source.customer_name OR
#      target.customer_email != source.customer_email
#    )
# MAGIC WHEN MATCHED THEN
#   UPDATE SET 
#     effective_end_date = CURRENT_DATE(),
#     is_current = 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## Insert New Versions for Changed Records

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Insert new versions for changed records
# MAGIC INSERT INTO datamodeling.gold.DimCustomers_SCD2
# MAGIC SELECT 
#   (SELECT COALESCE(MAX(DimCustomerKey), 0) FROM datamodeling.gold.DimCustomers_SCD2) + 
#     row_number() OVER (ORDER BY source.customer_id) as DimCustomerKey,
#   source.customer_id,
#   source.customer_name,
#   source.customer_email,
#   source.Customer_Name_Upper,
#   CURRENT_DATE() as effective_start_date,
#   CAST(NULL AS DATE) as effective_end_date,
#   1 as is_current,
#   COALESCE(target.version, 0) + 1 as version
# MAGIC FROM (
#   SELECT DISTINCT
#     customer_id,
#     customer_name,
#     customer_email,
#     Customer_Name_Upper
#   FROM datamodeling.silver.silver_table
# MAGIC ) source
# MAGIC LEFT JOIN (
#   SELECT 
#     customer_id,
#     MAX(version) as version
#   FROM datamodeling.gold.DimCustomers_SCD2
#   GROUP BY customer_id
# MAGIC ) target ON source.customer_id = target.customer_id
# MAGIC WHERE NOT EXISTS (
#   SELECT 1 
#   FROM datamodeling.gold.DimCustomers_SCD2 curr
#   WHERE curr.customer_id = source.customer_id 
#     AND curr.is_current = 1
#     AND curr.customer_name = source.customer_name
#     AND curr.customer_email = source.customer_email
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create SCD Type 2 Dimension: DimProducts_SCD2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create SCD2 Product Dimension
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.DimProducts_SCD2
# MAGIC AS
# MAGIC SELECT 
#   row_number() OVER (ORDER BY product_id) as DimProductKey,
#   product_id,
#   product_name,
#   product_category,
#   CURRENT_DATE() as effective_start_date,
#   CAST(NULL AS DATE) as effective_end_date,
#   1 as is_current,
#   1 as version
# MAGIC FROM (
#   SELECT DISTINCT
#     product_id,
#     product_name,
#     product_category
#   FROM datamodeling.silver.silver_table
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View current customers
# MAGIC SELECT * 
# MAGIC FROM datamodeling.gold.DimCustomers_SCD2
# MAGIC WHERE is_current = 1
# MAGIC ORDER BY customer_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View customer history (all versions)
# MAGIC SELECT 
#   customer_id,
#   customer_name,
#   customer_email,
#   effective_start_date,
#   effective_end_date,
#   is_current,
#   version
# MAGIC FROM datamodeling.gold.DimCustomers_SCD2
# MAGIC ORDER BY customer_id, version

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Count versions per customer
# MAGIC SELECT 
#   customer_id,
#   COUNT(*) as version_count,
#   MAX(version) as latest_version
# MAGIC FROM datamodeling.gold.DimCustomers_SCD2
# MAGIC GROUP BY customer_id
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY version_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Point-in-Time Query Example

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Query customer data as of a specific date
# MAGIC SELECT 
#   customer_id,
#   customer_name,
#   customer_email,
#   effective_start_date,
#   effective_end_date,
#   version
# MAGIC FROM datamodeling.gold.DimCustomers_SCD2
# MAGIC WHERE effective_start_date <= '2026-12-01'
#   AND (effective_end_date IS NULL OR effective_end_date > '2026-12-01')
# MAGIC ORDER BY customer_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary Statistics

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
#   'DimCustomers_SCD2' as table_name,
#   COUNT(*) as total_records,
#   SUM(CASE WHEN is_current = 1 THEN 1 ELSE 0 END) as current_records,
#   SUM(CASE WHEN is_current = 0 THEN 1 ELSE 0 END) as historical_records,
#   COUNT(DISTINCT customer_id) as unique_customers
# MAGIC FROM datamodeling.gold.DimCustomers_SCD2
