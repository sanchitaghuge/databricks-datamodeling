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
  - Added `Customer_Name_Upper` for standardization
  - Added `processDate` for tracking

### Gold Layer
Implements a **Star Schema** with the following tables:

#### Dimension Tables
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
│   └── Gold.py            # Gold layer dimensional modeling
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
- **Deduplication**: Dimension tables use `DISTINCT` to remove duplicates
- **Surrogate Keys**: All dimensions have auto-generated surrogate keys using `ROW_NUMBER()`
- **Star Schema**: Optimized for analytical queries with fact-dimension relationships

## Technologies
- **Platform**: Databricks
- **Language**: SQL, Python
- **Storage**: Delta Lake
- **Catalog**: Unity Catalog (`datamodeling`)

## Usage

### Running the Pipeline
1. **Bronze Layer**: Run `notebooks/Bronze.py` to ingest raw data
2. **Silver Layer**: Transformations applied automatically
3. **Gold Layer**: Run `notebooks/Gold.py` to create dimensional model

### Querying the Data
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

## Author
**Sanchita Ghuge**  
Data Engineer Professional  
[LinkedIn](https://www.linkedin.com/in/sanchita-ghuge/) | [GitHub](https://github.com/sanchitaghuge)

## License
MIT License
