"# AWS Glue Ecommerce Medallion Pipeline

This project demonstrates an end-to-end ecommerce data pipeline using AWS Glue, Apache Spark, and Amazon S3. Raw JSON order and product data is processed through the **Raw, Bronze, Silver, and Gold** layers to create clean, validated, and analytics-ready sales datasets.

## Architecture

```text
Raw JSON (S3)
     |
     v
Glue Job 1: Raw to Bronze
     |
     v
Bronze Parquet (S3)
     |
     v
Glue Job 2: Bronze to Silver
     |
     +--> Curated Orders
     |
     +--> Rejected Orders
            |
            v
Glue Job 3: Silver to Gold
     |
     +--> Daily Product Sales
     |
     +--> Category Sales
```

## Dataset

The sample data contains:

- `data/orders_001.json` - orders for `2026-03-20`
- `data/orders_002.json` - orders for `2026-03-21`
- `data/products_001.json` - ecommerce product master

The order data intentionally includes valid rows, duplicate IDs, blank values, invalid quantities and prices, unsupported date formats, unknown product IDs, and invalid statuses.

## S3 Structure

```text
s3://ecom-medallion-etl-s3/
|-- raw/
|   |-- orders/load_date=2026-03-20/
|   |-- orders/load_date=2026-03-21/
|   `-- products/load_date=2026-03-20/
|-- bronze/
|   |-- orders/
|   `-- products/
|-- silver/
|   |-- orders_curated/
|   `-- rejected_orders/
`-- gold/
    |-- daily_product_sales/
    `-- category_sales/
```

Create the required folders with the AWS CLI:

```bash
aws s3api put-object --bucket ecom-medallion-etl-s3 --key raw/orders/load_date=2026-03-20/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key raw/orders/load_date=2026-03-21/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key raw/products/load_date=2026-03-20/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key bronze/orders/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key bronze/products/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key silver/orders_curated/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key silver/rejected_orders/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key gold/daily_product_sales/
aws s3api put-object --bucket ecom-medallion-etl-s3 --key gold/category_sales/
```

Upload the sample files:

```bash
aws s3 cp data/orders_001.json s3://ecom-medallion-etl-s3/raw/orders/load_date=2026-03-20/
aws s3 cp data/orders_002.json s3://ecom-medallion-etl-s3/raw/orders/load_date=2026-03-21/
aws s3 cp data/products_001.json s3://ecom-medallion-etl-s3/raw/products/load_date=2026-03-20/
```

## Pipeline Layers

### 1. Raw Layer

The Raw layer stores source JSON data in the original upstream format. No cleanup or transformation is applied.

**Orders:**

| Column | Type |
|---|---|
| order_id | string |
| customer_id | string |
| product_id | string |
| order_date | string |
| quantity | integer |
| unit_price | double |
| order_status | string |

**Products:**

| Column | Type |
|---|---|
| product_id | string |
| product_name | string |
| category | string |
| brand | string |

### 2. Bronze Layer

`03_raw_to_bronze.py` reads raw order and product JSON files and writes them as partitioned Parquet datasets.

Additional metadata columns:

| Column | Purpose |
|---|---|
| source_file_name | Source file name |
| ingestion_timestamp | When the record was ingested |
| pipeline_run_id | Unique job run identifier |
| load_date | Partition date |

Bronze is append-only and preserves source values with minimal transformation.

**Required job arguments:**

- `--ORDERS_SOURCE_PATH`
- `--PRODUCTS_SOURCE_PATH`
- `--BRONZE_ORDERS_TARGET_PATH`
- `--BRONZE_PRODUCTS_TARGET_PATH`
- `--PIPELINE_RUN_ID`
- `--LOAD_DATE_MODE`
- `--LOAD_DATE_VALUE` - required only for `STATIC` mode

Supported `LOAD_DATE_MODE` values:

- `FROM_PATH` - extracts `load_date` from the S3 path
- `STATIC` - uses `LOAD_DATE_VALUE`
- `CURRENT_DATE` - uses the current system date

Example:

```text
--ORDERS_SOURCE_PATH s3://ecom-medallion-etl-s3/raw/orders/
--PRODUCTS_SOURCE_PATH s3://ecom-medallion-etl-s3/raw/products/
--BRONZE_ORDERS_TARGET_PATH s3://ecom-medallion-etl-s3/bronze/orders/
--BRONZE_PRODUCTS_TARGET_PATH s3://ecom-medallion-etl-s3/bronze/products/
--PIPELINE_RUN_ID run_20260320_01
--LOAD_DATE_MODE FROM_PATH
```

### 3. Silver Layer

`04_bronze_to_silver.py` validates and cleans Bronze orders, cleans and deduplicates the product master, and produces two Silver outputs.

#### Silver Curated Orders

Contains valid, deduplicated, standardized, and enriched orders:

| Column | Description |
|---|---|
| order_id | Validated order ID |
| customer_id | Validated customer ID |
| product_id | Validated product ID |
| product_name | Product name from master data |
| category | Product category |
| brand | Product brand |
| order_timestamp | Parsed order timestamp |
| order_date | Derived date |
| quantity | Integer quantity |
| unit_price | Double unit price |
| order_amount | `quantity * unit_price` |
| order_status | Lowercase status |
| load_date | Partition date |
| pipeline_run_id | Job run identifier |

#### Silver Rejected Orders

Contains bad source records in JSON form and the reason for rejection.

| Column | Description |
|---|---|
| raw_record | Original order fields serialized as JSON |
| rejection_reason | First validation failure |
| source_file_name | Source file name |
| load_date | Partition date |
| pipeline_run_id | Job run identifier |

The validation rules are:

- `order_id`, `customer_id`, and `product_id` must not be blank or null
- `order_date` must use a supported format
- `quantity` must be greater than zero
- `unit_price` must be greater than zero
- status must be `completed`, `pending`, or `cancelled`
- duplicate `order_id` values are rejected after the first occurrence

Supported order date formats:

- `yyyy-MM-dd HH:mm:ss`
- `yyyy/MM/dd HH:mm:ss`
- `yyyy-MM-dd'T'HH:mm:ss`

Example rejection reasons:

- `NULL_ORDER_ID`
- `NULL_CUSTOMER_ID`
- `NULL_PRODUCT_ID`
- `INVALID_ORDER_DATE`
- `NULL_QUANTITY`
- `INVALID_QUANTITY`
- `NULL_UNIT_PRICE`
- `INVALID_UNIT_PRICE`
- `INVALID_ORDER_STATUS`
- `DUPLICATE_ORDER_ID`

The product master removes blank product fields and deduplicates it by `product_id`. If an order's product is not found, `product_name`, `category`, and `brand` are set to `UNKNOWN`.

**Required job arguments:**

- `--BRONZE_ORDERS_PATH`
- `--BRONZE_PRODUCTS_PATH`
- `--SILVER_CURATED_PATH`
- `--SILVER_REJECTED_PATH`
- `--PIPELINE_RUN_ID`

Example:

```text
--BRONZE_ORDERS_PATH s3://ecom-medallion-etl-s3/bronze/orders/
--BRONZE_PRODUCTS_PATH s3://ecom-medallion-etl-s3/bronze/products/
--SILVER_CURATED_PATH s3://ecom-medallion-etl-s3/silver/orders_curated/
--SILVER_REJECTED_PATH s3://ecom-medallion-etl-s3/silver/rejected_orders/
--PIPELINE_RUN_ID run_20260321_02
```

### 4. Gold Layer

`05_silver_to_gold.py` reads curated Silver orders and creates business-ready aggregate tables.

Dynamic partition overwrite is enabled, so reprocessing one date refreshes only that date partition.

#### Daily Product Sales

One row per `order_date`, `product_id`, `product_name`, and `category`.

| Column | Description |
|---|---|
| order_date | Sales date |
| product_id | Product ID |
| product_name | Product name |
| category | Product category |
| total_orders | Distinct order count |
| total_quantity | Quantity sold |
| total_sales | Total sales amount |

#### Category Sales

One row per `order_date` and `category`.

| Column | Description |
|---|---|
| order_date | Sales date |
| category | Product category |
| total_orders | Distinct order count |
| total_quantity | Quantity sold |
| total_sales | Total sales amount |

**Required job arguments:**

- `--SILVER_CURATED_PATH`
- `--GOLD_DAILY_PRODUCT_SALES_PATH`
- `--GOLD_CATEGORY_SALES_PATH`
- `--PIPELINE_RUN_ID`

Example:

```text
--SILVER_CURATED_PATH s3://ecom-medallion-etl-s3/silver/orders_curated/
--GOLD_DAILY_PRODUCT_SALES_PATH s3://ecom-medallion-etl-s3/gold/daily_product_sales/
--GOLD_CATEGORY_SALES_PATH s3://ecom-medallion-etl-s3/gold/category_sales/
--PIPELINE_RUN_ID run_20260321_03
```

## AWS Glue Job Execution

Run the jobs in this order:

1. `03_raw_to_bronze.py`
2. `04_bronze_to_silver.py`
3. `05_silver_to_gold.py`

For each script:

1. Open AWS Glue Studio.
2. Create a Spark Python shell or Glue Spark job.
3. Upload the script or provide it through an S3 script location.
4. Select an IAM role that can read and write the project S3 bucket.
5. Add the required job parameters.
6. Run the job and verify the outputs in S3.

## S3 Output Layout

Bronze, Silver, and Gold use Parquet output.

```text
bronze/orders/load_date=2026-03-20/
bronze/orders/load_date=2026-03-21/
silver/orders_curated/load_date=2026-03-20/
silver/orders_curated/load_date=2026-03-21/
silver/rejected_orders/load_date=2026-03-20/
silver/rejected_orders/load_date=2026-03-21/
gold/daily_product_sales/order_date=2026-03-20/
gold/daily_product_sales/order_date=2026-03-21/
gold/category_sales/order_date=2026-03-20/
gold/category_sales/order_date=2026-03-21/
```

## Athena Validation Queries

After registering the data with AWS Glue Crawlers or creating Athena tables, sample checks can be run:

```sql
SELECT *
FROM daily_product_sales
ORDER BY order_date, total_sales DESC;
```

```sql
SELECT *
FROM category_sales
ORDER BY order_date, total_sales DESC;
```

```sql
SELECT rejection_reason, COUNT(*) AS rejected_count
FROM rejected_orders
GROUP BY rejection_reason
ORDER BY rejected_count DESC;
```

## Project Files

| File | Purpose |
|---|---|
| `01_prepare_s3_structure` | AWS CLI commands for creating S3 folders |
| `02_layer_wise_schema` | Schema and column definitions for each layer |
| `03_raw_to_bronze.py` | Ingest JSON data into partitioned Bronze Parquet |
| `04_bronze_to_silver.py` | Clean, validate, reject, deduplicate, and enrich data |
| `05_silver_to_gold.py` | Build reporting aggregates |
| `data/orders_001.json` | March 20 order data |
| `data/orders_002.json` | March 21 order data |
| `data/products_001.json` | Product master data |"
