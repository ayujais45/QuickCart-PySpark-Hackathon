# QuickCart – Large-Scale Data Processing Using PySpark

## Project Overview
QuickCart is a multi-channel e-commerce data processing project developed for the HCL Day 05 hackathon. It uses Apache Spark with Python (PySpark) to process large volumes of order and supporting business data from multiple CSV sources.

The supplied dataset contains 100,200 order records and related customer, product, payment, and delivery data.

## Technology Stack
- Python
- PySpark 4.3.0
- Apache Spark
- Hadoop client libraries 3.5.0 (bundled with the installed PySpark distribution)
- CSV input and Parquet output
- Visual Studio Code and PowerShell

## Dataset
The `data/raw/` directory contains:
- `orders.csv`
- `customers.csv`
- `products.csv`
- `payments.csv`
- `deliveries.csv`
- `DATA_RULES.md`

The orders dataset contains 100,200 rows and the following columns:
`order_id`, `order_date`, `customer_id`, `product_id`, `quantity`, `unit_price`, `discount`, `channel`, `city`.

## Project Structure
```text
QuickCart-PySpark-Hackathon/
├── data/
│   ├── raw/
│   ├── batch_2/
│   ├── processed/
│   ├── rejected/
│   ├── curated/
│   └── checkpoints/
├── src/
│   ├── ingestion/
│   ├── cleansing/
│   ├── integration/
│   ├── analytics/
│   ├── storage/
│   ├── performance/
│   ├── incremental/
│   └── validation/
├── config/
├── reports/
├── logs/
├── screenshots/
├── notebooks/
└── documentation/
```

## Team Work Allocation
- **Missions 1–5:** Distributed data ingestion, data quality and cleansing, multi-source integration, advanced transformations, and window functions.
- **Missions 6–9:** Partitioned storage, performance investigation, data reconciliation, and repeatable pipeline.
- **Pallavi:** SCD Type 2, data skew investigation, and the first four minimum validation checks.
- **Ayushi:** Incremental processing using checkpoint/watermark, too many small files, and minimum validation checks 5–8.

## Running the Project
1. Open the project folder in Visual Studio Code.
2. Activate the project's virtual environment:
   ```powershell
   .\venv\Scripts\Activate.ps1
   ```
3. Configure the local Spark network environment in the current PowerShell session:
   ```powershell
   $env:SPARK_LOCAL_IP = "127.0.0.1"
   $env:SPARK_LOCAL_HOSTNAME = "localhost"
   ```
4. Run the required Python scripts from the project root. Refer to each script's command-line arguments and the execution guide maintained by the team.

## Current Implementation Notes
- PySpark 4.3.0 starts successfully in local mode.
- The orders CSV loads successfully and contains 100,200 records.
- The orders schema has been inspected and confirmed.
- Parquet writing currently fails on this Windows environment because `HADOOP_HOME` and `hadoop.home.dir` are not configured and `winutils.exe` is unavailable. Parquet output and the dependent incremental-processing tests must be marked pending until this environment issue is resolved.
- The incremental-processing design uses `order_date` as an event-time watermark because the orders source does not contain an `updated_at` or `last_modified` field. This is a date-based demonstration, not full change-data capture (CDC). Late-arriving records with older event dates may not be captured by a simple date watermark.

## Documentation
- [Project Report](documentation/project_report.md)
- [Architecture](documentation/architecture.md)
- [Testing Report](documentation/testing_report.md)

