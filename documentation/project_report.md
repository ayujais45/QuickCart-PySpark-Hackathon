# QuickCart – Project Report

## 1. Introduction
QuickCart is a multi-channel e-commerce data processing project created for the HCL Day 05 hackathon on Large-Scale Data Processing Using PySpark. The project demonstrates how distributed data processing can be applied to order, customer, product, payment, and delivery datasets.

## 2. Problem Statement
E-commerce systems receive data from multiple sources and channels. Processing these datasets requires ingestion, cleansing, integration, transformation, analytics, storage optimization, reconciliation, and repeatable execution. The project addresses these needs using PySpark.

## 3. Objectives
- Load large CSV datasets using Spark.
- inspect and improve data quality.
- Integrate data from multiple business sources.
- Apply transformations and analytical operations.
- Use window functions for analytical requirements.
- Store processed data in a columnar format.
- Investigate partitioning and performance.
- Reconcile source and processed records.
- Support repeatable and incremental processing.
- Validate outputs using independent checks.

## 4. Dataset
The supplied raw dataset contains:
- `orders.csv`
- `customers.csv`
- `products.csv`
- `payments.csv`
- `deliveries.csv`
- `DATA_RULES.md`

The orders dataset contains 100,200 records. Its inspected columns are:
`order_id`, `order_date`, `customer_id`, `product_id`, `quantity`, `unit_price`, `discount`, `channel`, and `city`.

## 5. Technology Used
Python, PySpark 4.3.0, Apache Spark local mode, Hadoop client libraries 3.5.0, CSV files, and intended Parquet storage.

## 6. Work Allocation
- Missions 1–5: distributed ingestion, data quality and cleansing, multi-source integration, advanced transformations, and window functions.
- Missions 6–9: partitioned storage, performance investigation, data reconciliation, and repeatable pipeline.
- Pallavi: SCD Type 2, data skew investigation, and minimum validation checks 1–4.
- Ayushi: incremental processing using checkpoint/watermark (A2), too many small files (T02), and minimum validation checks 5–8.

## 7. Individual Contribution – Ayushi
The assigned responsibilities are:
1. Implement incremental processing using checkpoint/watermark logic.
2. Investigate and address the small-files problem.
3. Identify orders with multiple payment records and explain their treatment using the supplied data rules.
4. Identify orders missing payment or delivery records.
5. Independently verify top product and customer rankings.
6. Read saved Parquet output and verify its schema and row count.

Environment setup and initial investigation completed:
- Confirmed PySpark version 4.3.0.
- Confirmed Hadoop client API JAR version 3.5.0.
- Successfully started Spark in local mode.
- Loaded the orders dataset and confirmed 100,200 rows and nine columns.
- Identified a Windows Parquet-write blocker: Hadoop reports that `HADOOP_HOME` and `hadoop.home.dir` are unset.

## 8. Incremental Processing Design and Assumption
The orders source has an `order_date` field but no `updated_at` or `last_modified` field. Therefore, the proposed demonstration uses `order_date` as an event-time watermark and separates the source into two date-based batches using the agreed cutoff of 2025-01-01:
- Batch 1: dates before 2025-01-01.
- Batch 2: dates on or after 2025-01-01.

This is a simulated incremental-processing demonstration, not true CDC. A date-only watermark can miss late-arriving records whose event date is earlier than or equal to the saved watermark. This limitation should be considered in a production design.

## 9. Current Status and Limitations
Completed:
- Project structure created.
- Raw dataset files placed in `data/raw/`.
- Spark local-mode startup verified.
- Orders CSV successfully loaded and schema inspected.

In progress:
- Incremental processing script and checkpoint/watermark flow.
- Windows Hadoop configuration needed for Parquet writes.

Pending verification:
- Parquet output generation.
- Small-file optimization and measurement.
- Assigned payment/delivery/ranking validations.
- Final integrated pipeline test and final output counts.

Do not report pending tests as successful. Update this section with measured results after execution.

## 10. Conclusion
QuickCart demonstrates a PySpark-based approach to processing multi-source e-commerce data. The project has established the dataset, environment, and processing structure. Final performance, storage, and validation results will be added after the remaining implementation and integration tests are completed.
