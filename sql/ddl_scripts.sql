-- Databricks Data Modeling - DDL Scripts
-- Author: Sanchita Ghuge
-- Description: Table creation scripts for medallion architecture

-- ============================================
-- BRONZE LAYER
-- ============================================

-- Source Data Table
CREATE TABLE IF NOT EXISTS datamodeling.default.source_data (
  order_id INT,
  order_date DATE,
  customer_id INT,
  customer_name VARCHAR(100),
  customer_email VARCHAR(100),
  product_id INT,
  product_name VARCHAR(100),
  product_category VARCHAR(50),
  quantity INT,
  unit_price DECIMAL(10,2),
  payment_type VARCHAR(50),
  country VARCHAR(50),
  last_updated DATE
)
USING DELTA;

-- Bronze Table
CREATE TABLE IF NOT EXISTS datamodeling.bronze.bronze_table (
  order_id INT,
  order_date DATE,
  customer_id INT,
  customer_name VARCHAR(100),
  customer_email VARCHAR(100),
  product_id INT,
  product_name VARCHAR(100),
  product_category VARCHAR(50),
  quantity INT,
  unit_price DECIMAL(10,2),
  payment_type VARCHAR(50),
  country VARCHAR(50),
  last_updated DATE
)
USING DELTA;

-- ============================================
-- SILVER LAYER
-- ============================================

CREATE TABLE IF NOT EXISTS datamodeling.silver.silver_table (
  order_id INT,
  order_date DATE,
  customer_id INT,
  customer_name VARCHAR(100),
  customer_email VARCHAR(100),
  product_id INT,
  product_name VARCHAR(100),
  product_category VARCHAR(50),
  quantity INT,
  unit_price DECIMAL(10,2),
  payment_type VARCHAR(50),
  country VARCHAR(50),
  last_updated DATE,
  Customer_Name_Upper STRING,
  processDate DATE
)
USING DELTA;

-- ============================================
-- GOLD LAYER - DIMENSION TABLES
-- ============================================

-- Dimension: Customers
CREATE TABLE IF NOT EXISTS datamodeling.gold.DimCustomers (
  customer_id INT,
  customer_email VARCHAR(100),
  customer_name VARCHAR(100),
  Customer_Name_Upper STRING,
  DimCustomerKey INT
)
USING DELTA;

-- Dimension: Products
CREATE TABLE IF NOT EXISTS datamodeling.gold.DimProducts (
  product_id INT,
  product_name VARCHAR(100),
  product_category VARCHAR(50),
  DimProductKey INT
)
USING DELTA;

-- Dimension: Regions
CREATE TABLE IF NOT EXISTS datamodeling.gold.DimRegions (
  country VARCHAR(50),
  DimRegionKey INT
)
USING DELTA;

-- Dimension: Payments
CREATE TABLE IF NOT EXISTS datamodeling.gold.DimPayments (
  payment_type VARCHAR(50),
  DimPaymentKey INT
)
USING DELTA;

-- Dimension: Sales
CREATE TABLE IF NOT EXISTS datamodeling.gold.DimSales (
  order_id INT,
  order_date DATE,
  customer_id INT,
  customer_name VARCHAR(100),
  Customer_Name_Upper STRING,
  customer_email VARCHAR(100),
  product_id INT,
  product_name VARCHAR(100),
  product_category VARCHAR(50),
  country VARCHAR(50),
  payment_type VARCHAR(50),
  last_updated DATE,
  processDate DATE,
  DimSaleKey INT
)
USING DELTA;

-- ============================================
-- GOLD LAYER - FACT TABLE
-- ============================================

CREATE TABLE IF NOT EXISTS datamodeling.gold.FactSales (
  DimSaleKey INT,
  DimCustomerKey INT,
  DimProductKey INT,
  DimRegionKey INT,
  DimPaymentKey INT,
  quantity INT,
  unit_price DECIMAL(10,2)
)
USING DELTA;

-- ============================================
-- SAMPLE ANALYTICAL QUERIES
-- ============================================

-- Total revenue by product category
SELECT 
  p.product_category,
  SUM(f.quantity * f.unit_price) as total_revenue,
  SUM(f.quantity) as total_quantity
FROM datamodeling.gold.FactSales f
JOIN datamodeling.gold.DimProducts p ON f.DimProductKey = p.DimProductKey
GROUP BY p.product_category
ORDER BY total_revenue DESC;

-- Revenue by country
SELECT 
  r.country,
  SUM(f.quantity * f.unit_price) as total_revenue
FROM datamodeling.gold.FactSales f
JOIN datamodeling.gold.DimRegions r ON f.DimRegionKey = r.DimRegionKey
GROUP BY r.country
ORDER BY total_revenue DESC;

-- Top customers by revenue
SELECT 
  c.customer_name,
  c.customer_email,
  SUM(f.quantity * f.unit_price) as total_revenue
FROM datamodeling.gold.FactSales f
JOIN datamodeling.gold.DimCustomers c ON f.DimCustomerKey = c.DimCustomerKey
GROUP BY c.customer_name, c.customer_email
ORDER BY total_revenue DESC
LIMIT 10;
