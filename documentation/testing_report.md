# QuickCart – Testing Report

## 1. Purpose

This report documents environment setup, source-data checks, incremental processing, Parquet storage optimization, and assigned validation tests for the QuickCart PySpark project.

## 2. Environment and Source Checks

| Test ID | Test | Actual Result | Status |
|---|---|---|---|
| ENV-01 | Import PySpark and display version | PySpark 4.3.0 confirmed | PASS |
| ENV-02 | Start Spark in local mode | Spark session started successfully | PASS |
| ENV-03 | Inspect Hadoop client API JAR | Hadoop client API 3.5.0 identified | PASS |
| SRC-01 | Read orders CSV | 100,200 source records loaded | PASS |
| SRC-02 | Inspect orders schema | Nine expected columns confirmed | PASS |
| STORE-01 | Write and read Parquet | Successful after configuring HADOOP_HOME and winutils | PASS |

## 3. Confirmed Orders Schema

| Column | Spark Type |
|---|---|
| order_id | string |
| order_date | string |
| customer_id | string |
| product_id | string |
| quantity | integer |
| unit_price | double |
| discount | double |
| channel | string |
| city | string |

## 4. Incremental Processing – A2

The incremental processing implementation uses order_date as an event-time watermark.

Since the supplied dataset does not contain a modification timestamp or a separate incoming batch, two simulated batches were created using the cutoff date 2025-01-01.

- Batch 1: Orders before 2025-01-01.
- Batch 2: Orders on or after 2025-01-01.

### Results

| Metric | Batch 1 | Batch 2 |
|---|---:|---:|
| Records processed | 49,741 | 49,859 |
| Updated watermark | 2024-12-31 | 2025-12-30 |
| Parquet output | Created | Created |
| Checkpoint | Saved | Saved |

Additional source-level checks:
- Invalid date records: 400
- Duplicate records identified: 200
- Total valid unique records processed: 99,600

Separate checkpoint files were maintained for the two simulated batches. Re-running Batch 1 with its existing checkpoint returned zero new records and left the existing output unchanged.

**Implementation limitation:** This is a date-based incremental simulation, not true CDC. Late-arriving records with older event dates are not captured by the watermark approach.

Status: PASS for the supplied dataset and simulated batches.

## 5. Small File Optimization – T02

The optimization implementation used PySpark `coalesce(4)` to reduce the number of Parquet output files.

### Before and After Comparison

| Metric | Before | After |
|---|---:|---:|
| Batch 1 Parquet files | 200 | 4 |
| Batch 2 Parquet files | 200 | 4 |
| Total Parquet files | 400 | 8 |
| Batch 1 records | 49,741 | 49,741 |
| Batch 2 records | 49,859 | 49,859 |

**Result:** Parquet file count reduced by 98%, with all records preserved.

Status: PASS.

## 6. Assigned Validation Tests

### VAL-05 – Multiple Payment Records

- Total payment records inspected: 95,000.
- Orders with multiple payment records: 1.
- Identified order: ORD-9999999.
- Payment records for this order: 120.
- Unique payment IDs: 120.
- Total recorded payment amount: 4,741,302.59.
- Repeated payment IDs: 0.
- Payment statuses: FAILED, CAPTURED, PENDING, REFUNDED.

**Expected treatment:** Preserve payment records for reconciliation. Distinguish successful, failed, pending, and refunded transactions before calculating collected revenue. Do not automatically delete multiple payment records.

Status: PASS.

### VAL-06 – Missing Payment and Delivery Records

| Check | Result |
|---|---:|
| Distinct orders | 99,920 |
| Orders missing payment records | 5,117 |
| Orders missing delivery records | 8,091 |

Missing records were identified using Spark left anti joins on order_id. Separate reconciliation reports were generated for missing payments and missing deliveries.

**Expected treatment:** Flag unmatched orders for investigation rather than silently removing them.

Status: PASS.

### VAL-07 – Ranking Verification

Top 10 product and customer rankings were independently calculated using the Spark DataFrame API and Spark SQL.

| Verification | Result |
|---|---|
| Top 10 product rankings | Match: True |
| Top 10 customer rankings | Match: True |
| Overall validation | PASS |

Top results:
- Top product: PROD-00224 – 545 units.
- Top customer: CUST-999999 – 324 units.

Both aggregation approaches produced matching rankings.

Status: PASS.

### VAL-08 – Parquet Schema and Row Count Verification

Saved optimized Parquet datasets were read back using Spark.

| Dataset | Expected Rows | Actual Rows | Status |
|---|---:|---:|---|
| Batch 1 | 49,741 | 49,741 | PASS |
| Batch 2 | 49,859 | 49,859 | PASS |

Both schemas were successfully inspected. Each dataset contains the expected ten columns, including the parsed order date field.

Status: PASS.

## 7. Generated Test Evidence

The following screenshots should be included in the project evidence folder:

1. A2_Batch1_Parquet_Verification.png
2. A2_Batch2.png
3. A2_Watermark_Checkpoints.png
4. T02_Before_Optimization.png
5. T02_After_Optimization.png
6. Validation_5_Multiple_Payments.png
7. Validation_6_Missing_Records.png
8. Validation_7_Ranking_Verification.png
9. Validation_8_Parquet_Verification.png

## 8. Generated Reports

- reports/incremental/
- reports/validation/multiple_payment_orders/
- reports/validation/orders_missing_payments/
- reports/validation/orders_missing_deliveries/
- reports/validation/top_10_products/
- reports/validation/top_10_customers/

## 9. Final Test Summary

| Area | Result |
|---|---|
| Environment and Spark setup | PASS |
| CSV source reading | PASS |
| Parquet storage configuration | PASS |
| Incremental processing | PASS |
| Small file optimization | PASS |
| Multiple payment validation | PASS |
| Missing payment and delivery validation | PASS |
| Ranking verification | PASS |
| Parquet schema and row count verification | PASS |

**Overall Result:** All assigned implementation and validation tasks were executed successfully against the supplied QuickCart dataset. The incremental processing approach uses simulated date-based batches and has the limitations documented above.