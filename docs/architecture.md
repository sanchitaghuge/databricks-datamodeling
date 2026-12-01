# Data Architecture Documentation

## Medallion Architecture Overview

This project implements the **Medallion Architecture** pattern, a data design pattern used to logically organize data in a lakehouse, with the goal of incrementally improving the structure and quality of data as it flows through each layer.

```
┌─────────────┐
│   Bronze    │  Raw data ingestion
│   Layer     │  - Incremental loading
└──────┬──────┘  - Minimal transformation
       │
       ▼
┌─────────────┐
│   Silver    │  Cleaned & enriched data
│   Layer     │  - Data quality checks
└──────┬──────┘  - Standardization
       │
       ▼
┌─────────────┐
│    Gold     │  Business-level aggregates
│   Layer     │  - Star schema
└─────────────┘  - Analytics-ready
```

## Layer Details

### Bronze Layer (Raw)
**Purpose**: Capture raw data as-is from source systems

**Tables**:
- `datamodeling.default.source_data` - Original source data
- `datamodeling.bronze.bronze_table` - Bronze copy with load tracking

**Key Features**:
- Incremental loading based on `order_date`
- Tracks last successful load date
- No data transformation
- Preserves data lineage

**Schema**:
```sql
order_id INT
order_date DATE
customer_id INT
customer_name VARCHAR(100)
customer_email VARCHAR(100)
product_id INT
product_name VARCHAR(100)
product_category VARCHAR(50)
quantity INT
unit_price DECIMAL(10,2)
payment_type VARCHAR(50)
country VARCHAR(50)
last_updated DATE
```

### Silver Layer (Cleaned)
**Purpose**: Cleaned, conformed, and enriched data

**Tables**:
- `datamodeling.silver.silver_table`

**Transformations**:
- Added `Customer_Name_Upper` - Standardized customer names
- Added `processDate` - Processing timestamp for audit
- Data quality validations (future enhancement)

**Schema**: Bronze schema + enrichment columns

### Gold Layer (Business)
**Purpose**: Business-level aggregates optimized for analytics

**Design Pattern**: Star Schema

#### Dimension Tables

1. **DimCustomers**
   - Surrogate Key: `DimCustomerKey`
   - Business Key: `customer_id`
   - Attributes: name, email, standardized name
   - Type: Type 1 SCD (overwrite)

2. **DimProducts**
   - Surrogate Key: `DimProductKey`
   - Business Key: `product_id`
   - Attributes: name, category
   - Type: Type 1 SCD

3. **DimRegions**
   - Surrogate Key: `DimRegionKey`
   - Business Key: `country`
   - Type: Type 1 SCD

4. **DimPayments**
   - Surrogate Key: `DimPaymentKey`
   - Business Key: `payment_type`
   - Type: Type 1 SCD

5. **DimSales**
   - Surrogate Key: `DimSaleKey`
   - Business Key: `order_id`
   - Contains order-level details
   - Type: Type 1 SCD

#### Fact Table

**FactSales**
- Grain: One row per order line item
- Foreign Keys: All dimension surrogate keys
- Measures: `quantity`, `unit_price`
- Derived Measures: `revenue = quantity * unit_price`

```sql
FactSales
├── DimSaleKey (FK)
├── DimCustomerKey (FK)
├── DimProductKey (FK)
├── DimRegionKey (FK)
├── DimPaymentKey (FK)
├── quantity (Measure)
└── unit_price (Measure)
```

## Star Schema Diagram

```
        ┌──────────────┐
        │ DimCustomers │
        └───────┬──────┘
                │
┌───────────────┼───────────────┐
│               │               │
│         ┌─────▼─────┐         │
│         │           │         │
│    ┌────┤ FactSales ├────┐    │
│    │    │           │    │    │
│    │    └─────┬─────┘    │    │
│    │          │          │    │
▼    ▼          ▼          ▼    ▼
┌────────┐  ┌────────┐  ┌────────┐
│  Dim   │  │  Dim   │  │  Dim   │
│Products│  │Regions │  │Payments│
└────────┘  └────────┘  └────────┘
```

## Data Flow

1. **Ingestion** (Bronze)
   - Source → Bronze table
   - Incremental load based on `order_date`
   - Idempotent operation

2. **Transformation** (Silver)
   - Bronze → Silver
   - Add derived columns
   - Apply business rules

3. **Modeling** (Gold)
   - Silver → Dimensions (deduplicated)
   - Silver → Fact (with dimension keys)
   - Surrogate keys via `ROW_NUMBER()`

## Design Decisions

### Surrogate Keys
- **Why**: Protects against source system key changes
- **Implementation**: `ROW_NUMBER() OVER (ORDER BY business_key)`
- **Type**: Integer, auto-generated

### Deduplication
- **Method**: `DISTINCT` in CTE before surrogate key assignment
- **Reason**: Ensures dimension uniqueness

### Join Strategy
- **Type**: LEFT JOIN from fact to dimensions
- **Reason**: Preserves all fact records even if dimension lookup fails

### SCD Type
- **Current**: Type 1 (overwrite)
- **Future**: Can extend to Type 2 for historical tracking

## Performance Considerations

1. **Partitioning** (Future)
   - Partition fact table by `order_date`
   - Improves query performance for time-based filters

2. **Indexing** (Future)
   - Z-order on frequently filtered columns
   - Optimize for common query patterns

3. **Incremental Processing**
   - Bronze layer already implements incremental load
   - Can extend to Silver and Gold layers

## Query Patterns

### Revenue Analysis
```sql
SELECT 
  p.product_category,
  r.country,
  SUM(f.quantity * f.unit_price) as revenue
FROM FactSales f
JOIN DimProducts p ON f.DimProductKey = p.DimProductKey
JOIN DimRegions r ON f.DimRegionKey = r.DimRegionKey
GROUP BY p.product_category, r.country;
```

### Customer Analysis
```sql
SELECT 
  c.customer_name,
  COUNT(DISTINCT f.DimSaleKey) as order_count,
  SUM(f.quantity * f.unit_price) as lifetime_value
FROM FactSales f
JOIN DimCustomers c ON f.DimCustomerKey = c.DimCustomerKey
GROUP BY c.customer_name;
```

## Future Enhancements

1. **Data Quality**
   - Add data quality checks in Silver layer
   - Implement data validation rules
   - Create audit tables

2. **Slowly Changing Dimensions**
   - Implement Type 2 SCD for historical tracking
   - Add effective date columns
   - Track dimension changes over time

3. **Aggregates**
   - Create aggregate tables for common queries
   - Daily/monthly revenue summaries
   - Customer lifetime value tables

4. **Orchestration**
   - Implement with Databricks Workflows
   - Add error handling and notifications
   - Schedule regular refreshes

5. **Testing**
   - Unit tests for transformations
   - Data quality tests
   - Integration tests

## Monitoring & Observability

### Metrics to Track
- Row counts per layer
- Load duration
- Data freshness
- Failed records
- Dimension cardinality

### Audit Tables (Future)
```sql
CREATE TABLE audit.pipeline_runs (
  run_id STRING,
  layer STRING,
  table_name STRING,
  rows_processed INT,
  start_time TIMESTAMP,
  end_time TIMESTAMP,
  status STRING
);
```

## References

- [Databricks Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
- [Delta Lake Best Practices](https://docs.databricks.com/delta/best-practices.html)
- [Star Schema Design](https://en.wikipedia.org/wiki/Star_schema)
