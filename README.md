# Databricks Data Modeling Project

## Overview
This project implements a **Medallion Architecture** (Bronze → Silver → Gold) data modeling solution in Databricks, transforming raw sales data into a dimensional model optimized for analytics.

## Architecture

### Bronze Layer
- **Table**: `datamodeling.default.source_data`
- **Purpose**: Raw data ingestion with incremental loading
- **Features**: 
  - Incremental load logic based on `order_date`
  - Tracks last load date for efficient processing

### Silver Layer
- **Table**: `datamodeling.silver.silver_table`
- **Purpose**: Cleaned and enriched data
- **Transformations**:
  - Standardize customer names (uppercase)
  - Trim whitespace from text fields
  - Add processing timestamp
  - Data quality validations
  - Remove null critical fields

### Gold Layer
Implements a **Star Schema** with the following tables:

#### Dimension Tables (Type 1 SCD)
1. **DimCustomers** - Customer dimension
   - `DimCustomerKey` (surrogate key)
   - `customer_id`, `customer_name`, `customer_email`
   - Deduplicated customer records

2. **DimProducts** - Product dimension
   - `DimProductKey` (surrogate key)
   - `product_id`, `product_name`, `product_category`

3. **DimRegions** - Region dimension
   - `DimRegionKey` (surrogate key)
   - `country`

4. **DimPayments** - Payment type dimension
   - `DimPaymentKey` (surrogate key)
   - `payment_type`

5. **DimSales** - Sales dimension
   - `DimSaleKey` (surrogate key)
   - Order-level details

#### Dimension Tables (Type 2 SCD - Historical Tracking)
1. **DimCustomers_SCD2** - Customer dimension with history
   - Tracks changes over time
   - `effective_start_date`, `effective_end_date`
   - `is_current` flag (1=current, 0=historical)
   - `version` number for tracking changes

2. **DimProducts_SCD2** - Product dimension with history
   - Same SCD2 structure as customers

#### Fact Table
- **FactSales** - Sales transactions
  - Foreign keys to all dimension tables
  - Measures: `quantity`, `unit_price`

## Project Structure
```
databricks-datamodeling/
├── README.md
├── notebooks/
│   ├── Bronze.py          # Bronze layer ingestion logic
│   ├── Silver.py          # Silver layer cleaning & enrichment
│   ├── Gold.py            # Gold layer dimensional modeling (Type 1 SCD)
│   └── Gold_SCD2.py       # Gold layer with SCD Type 2 implementation
├── sql/
│   └── ddl_scripts.sql    # Table creation scripts
└── docs/
    └── architecture.md     # Detailed architecture documentation
```

## Data Model

### Source Schema
- `order_id`, `order_date`
- `customer_id`, `customer_name`, `customer_email`
- `product_id`, `product_name`, `product_category`
- `quantity`, `unit_price`
- `payment_type`, `country`
- `last_updated`

### Key Features
- **Incremental Loading**: Bronze layer tracks last load date
- **Data Quality**: Silver layer validates and cleanses data
- **Deduplication**: Dimension tables use `DISTINCT` to remove duplicates
- **Surrogate Keys**: All dimensions have auto-generated surrogate keys using `ROW_NUMBER()`
- **Star Schema**: Optimized for analytical queries with fact-dimension relationships
- **SCD Type 2**: Historical tracking for customer and product changes

## SCD Type 2 Features

### What is SCD Type 2?
Slowly Changing Dimension Type 2 tracks historical changes by creating new records for each change, preserving the full history.

### Implementation Details
- **effective_start_date**: When this version became active
- **effective_end_date**: When this version expired (NULL for current)
- **is_current**: Flag indicating current version (1=current, 0=historical)
- **version**: Version number for tracking changes

### Point-in-Time Queries
```sql
-- Query customer data as of a specific date
SELECT 
  customer_id,
  customer_name,
  customer_email
FROM datamodeling.gold.DimCustomers_SCD2
WHERE effective_start_date <= '2026-12-01'
  AND (effective_end_date IS NULL OR effective_end_date > '2026-12-01')
```

## Technologies
- **Platform**: Databricks
- **Language**: SQL, Python (PySpark)
- **Storage**: Delta Lake
- **Catalog**: Unity Catalog (`datamodeling`)

## Usage

### Running the Pipeline
1. **Bronze Layer**: Run `notebooks/Bronze.py` to ingest raw data
2. **Silver Layer**: Run `notebooks/Silver.py` to clean and enrich data
3. **Gold Layer (Type 1)**: Run `notebooks/Gold.py` to create dimensional model
4. **Gold Layer (Type 2)**: Run `notebooks/Gold_SCD2.py` for historical tracking

### Querying the Data

#### Basic Revenue Analysis
```sql
-- Example: Sales by product category
SELECT 
  p.product_category,
  SUM(f.quantity * f.unit_price) as total_revenue
FROM datamodeling.gold.FactSales f
JOIN datamodeling.gold.DimProducts p ON f.DimProductKey = p.DimProductKey
GROUP BY p.product_category
ORDER BY total_revenue DESC;
```

#### Historical Analysis (SCD2)
```sql
-- View customer history
SELECT 
  customer_id,
  customer_name,
  customer_email,
  effective_start_date,
  effective_end_date,
  is_current,
  version
FROM datamodeling.gold.DimCustomers_SCD2
ORDER BY customer_id, version;
```

## Author
**Sanchita Ghuge**  
Data Engineer Professional  
[LinkedIn](https://www.linkedin.com/in/sanchita-ghuge/) | [GitHub](https://github.com/sanchitaghuge)

## License
MIT License
