# QuickCart – Large-Scale Data Processing Using PySpark

## 1. Project Overview

QuickCart is a multi-channel e-commerce data processing project developed as part of the HCL Day 05 Hackathon.

The project uses Python and Apache PySpark to process large volumes of e-commerce data from multiple CSV sources. It focuses on distributed data processing, data quality, multi-source integration, incremental processing, performance optimization, data validation, and analytical reporting.

The supplied dataset contains 100,200 order records along with related customer, product, payment, and delivery information.

## 2. Technology Stack

- Python
- PySpark 4.3.0
- Apache Spark
- Hadoop client libraries 3.5.0
- CSV and Parquet
- Spark SQL
- Visual Studio Code
- PowerShell
- MySQL (for the team's database-related work)

## 3. Dataset Description

The `data/raw/` directory contains the following source files:

| File | Description |
|---|---|
| `orders.csv` | E-commerce order transactions |
| `customers.csv` | Customer master information |
| `products.csv` | Product master information |
| `payments.csv` | Payment transaction records |
| `deliveries.csv` | Delivery and shipment information |
| `DATA_RULES.md` | Dataset rules and validation requirements |

The orders dataset contains 100,200 records with the following columns:

`order_id`, `order_date`, `customer_id`, `product_id`, `quantity`, `unit_price`, `discount`, `channel`, `city`.

## 4. Project Structure

```text
QuickCart-PySpark-Hackathon/
│
├── data/
│   ├── raw/
│   ├── batch_2/
│   ├── processed/
│   │   ├── incremental/
│   │   └── optimized/
│   ├── rejected/
│   ├── curated/
│   └── checkpoints/
│
├── src/
│   ├── ingestion/
│   ├── cleansing/
│   ├── integration/
│   ├── analytics/
│   ├── storage/
│   ├── performance/
│   ├── incremental/
│   └── validation/
│
├── config/
├── reports/
│   ├── incremental/
│   └── validation/
│
├── logs/
├── screenshots/
├── notebooks/
└── documentation/
    ├── project_report.md
    ├── architecture.md
    └── testing_report.md
```

## 5. Team Work Allocation

| Team Member | Assigned Work |
|---|---|
| Chalamsetty Nivas Krishna | Missions 1–5: Distributed Data Ingestion, Data Quality and Cleansing, Multi-Source Integration, Advanced Transformations, and Window Functions |
| Duttala Navadeep Reddy | Missions 6–9: Partitioned Storage, Performance Investigation, Data Reconciliation, and Repeatable Pipeline |
| Jangam Pallavi | A1 – SCD Type 2, T01 – Data Skew Investigation, and Minimum Validation Checks 1–4 |
| Ayushi Jaiswal | A2 – Incremental Processing, T02 – Small File Optimization, and Minimum Validation Checks 5–8 |

## 6. Individual Implementation – Ayushi Jaiswal

The following tasks were implemented and tested:

### A2 – Incremental Processing Using Checkpoint and Watermark

- Implemented incremental processing using PySpark.
- Used `order_date` as the event-time watermark because the source dataset does not contain an `updated_at` or `last_modified` column.
- Divided the historical dataset into two simulated date-based batches.
- Maintained separate watermark checkpoint files for each batch.
- Processed valid unique records and separated invalid-date and duplicate records.
- Saved processed data in Parquet format.

**Results:**

| Metric | Result |
|---|---:|
| Batch 1 records | 49,741 |
| Batch 2 records | 49,859 |
| Total processed records | 99,600 |
| Invalid date records | 400 |
| Duplicate records quarantined | 200 |

Implementation: `src/incremental/incremental_processing.py`

### T02 – Too Many Small Files Optimization

- Identified the small-file problem in the generated Parquet outputs.
- Used PySpark `coalesce(4)` to reduce the number of output files.
- Optimized both incremental batches.
- Verified that the record counts remained unchanged after optimization.

**Results:**

| Metric | Before | After |
|---|---:|---:|
| Batch 1 Parquet files | 200 | 4 |
| Batch 2 Parquet files | 200 | 4 |
| Total Parquet files | 400 | 8 |

**Overall file count reduction: 98%.**

Implementation: `src/performance/small_file_optimization.py`

### Minimum Validation Checks

**Validation 5 – Multiple Payment Records**

- Identified orders associated with multiple payment records.
- Found one order with 120 payment records.
- Examined payment statuses and payment amounts.
- Recommended preserving payment records and distinguishing captured, failed, pending, and refunded transactions before revenue calculations.

**Validation 6 – Missing Payment and Delivery Records**

- Used Spark joins to identify orders without matching payment or delivery records.
- Identified 5,117 orders missing payment records.
- Identified 8,091 orders missing delivery records.
- Generated separate exception reports.

**Validation 7 – Ranking Verification**

- Calculated the top 10 products and customers using PySpark DataFrame aggregation.
- Independently verified the rankings using Spark SQL.
- Confirmed that both approaches produced matching results.

**Validation 8 – Parquet Schema and Row Count Verification**

- Read the saved optimized Parquet datasets.
- Verified the schema and record counts for both batches.
- Confirmed that the saved output matched the expected record counts.

## 7. Important Implementation Notes

- PySpark 4.3.0 was successfully configured and executed in local mode.
- Windows Hadoop configuration was resolved using `HADOOP_HOME` and `winutils.exe`.
- Parquet writing and reading were successfully tested.
- The incremental implementation demonstrates simulated date-based batch processing, not full change-data capture (CDC).
- Since `order_date` is used as the watermark, late-arriving records with older event dates may not be captured by a simple date watermark.
- Both optimized batches preserved their original processed record counts.

## 8. Running the Project

### Step 1: Clone the Repository

```powershell
git clone https://github.com/ayujais45/QuickCart-PySpark-Hackathon.git
cd QuickCart-PySpark-Hackathon
```

### Step 2: Create and Activate Virtual Environment

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

### Step 3: Install Dependencies

```powershell
pip install -r requirements.txt
```

### Step 4: Configure Java and Hadoop

Set the paths according to the local system installation:

```powershell
$env:JAVA_HOME = "C:\Path\To\Your\JDK"
$env:HADOOP_HOME = "C:\Path\To\Your\Hadoop"
$env:Path = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"
```

### Step 5: Configure Spark Local Network

```powershell
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:SPARK_LOCAL_HOSTNAME = "localhost"
```

### Step 6: Execute Individual Scripts

Run the required Python scripts from the project root.

**Incremental Processing:**

```powershell
python src/incremental/incremental_processing.py
```

**Small File Optimization:**

```powershell
python src/performance/small_file_optimization.py
```

**Validation Scripts:**

```powershell
python src/validation/validation_5_multiple_payments.py
python src/validation/validation_6_missing_records.py
python src/validation/validation_7_ranking_verification.py
python src/validation/validation_8_parquet_verification.py
```

## 9. Reports and Screenshots

Generated reports are available under:

- `reports/incremental/`
- `reports/validation/`

Screenshots demonstrating execution and verification are available under:

- `screenshots/`

The screenshots cover incremental batch processing, watermark checkpoints, small-file optimization, multiple payment records, missing records, ranking verification, and Parquet schema and row-count validation.

## 10. Documentation

- [Project Report](documentation/project_report.md)
- [Architecture](documentation/architecture.md)
- [Testing Report](documentation/testing_report.md)

## 11. GitHub Repository

**Repository:** https://github.com/ayujais45/QuickCart-PySpark-Hackathon

## 12. Conclusion

The QuickCart project demonstrates the use of PySpark for large-scale e-commerce data processing. It covers distributed processing concepts, data quality, incremental batch execution, Parquet storage, small-file optimization, and independent validation using DataFrame operations and Spark SQL.

The assigned A2, T02, and Validation 5–8 tasks were successfully implemented, executed, and documented as part of the hackathon.

