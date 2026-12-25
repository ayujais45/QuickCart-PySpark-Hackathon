# QuickCart – Testing Report

## 1. Purpose
This report records environment checks, source-data checks, functional tests, and validation tests for the QuickCart PySpark project.

## 2. Environment and Source Checks

| Test ID | Test | Expected Result | Actual Result | Status |
|---|---|---|---|---|
| ENV-01 | Import PySpark and display version | PySpark imports successfully | Version 4.3.0 confirmed | PASS |
| ENV-02 | Start Spark in local mode | Spark session starts | Spark local-mode startup and `range(5).show()` succeeded | PASS |
| ENV-03 | Inspect Hadoop client API JAR | Identify bundled Hadoop client version | `hadoop-client-api-3.5.0.jar` found | PASS |
| SRC-01 | Read orders CSV | Source loads successfully | 100,200 rows loaded | PASS |
| SRC-02 | Inspect orders schema | Confirm expected fields and types | Nine columns confirmed; `order_date` is string | PASS |
| STORE-01 | Write a small DataFrame to Parquet | Parquet output is created | Failed: `HADOOP_HOME` and `hadoop.home.dir` are unset | BLOCKED |

## 3. Confirmed Orders Schema

| Column | Spark type |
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

## 4. Functional and Minimum Validation Test Plan

The following tests must be executed after the required source and processed outputs are available.

| Test ID | Validation | Expected verification | Status |
|---|---|---|---|
| VAL-05 | Find orders with multiple payment records | Identify affected orders and explain treatment using `DATA_RULES.md` | PENDING |
| VAL-06 | Find orders missing payment or delivery records | Identify unmatched order IDs for each relationship | PENDING |
| VAL-07 | Verify top product/customer rankings | Compare window-function rankings with independent aggregate calculations | PENDING |
| VAL-08 | Read saved Parquet output | Confirm stored schema and row count match the intended output | BLOCKED – Parquet write issue |

## 5. Additional Assigned Tests

| Test ID | Test | Expected verification | Status |
|---|---|---|---|
| A2-01 | Process first simulated date batch | Process eligible records and save checkpoint | PENDING |
| A2-02 | Process second simulated date batch | Process records beyond the saved watermark | PENDING |
| A2-03 | Re-run an already processed batch | No duplicate processing; checkpoint remains consistent | PENDING |
| T02-01 | Inspect number and size of output files | Establish baseline small-file condition | PENDING |
| T02-02 | Consolidate output partitions/files | Confirm reduced file count and unchanged row count | PENDING |

## 6. Current Blocker
A minimal Spark DataFrame write to Parquet fails on Windows with:
`HADOOP_HOME and hadoop.home.dir are unset`.

The current environment has PySpark 4.3.0 and Hadoop client API JAR 3.5.0. Spark session startup and CSV reading work, but Parquet write functionality is not yet verified. Do not mark storage-dependent tests as passed until the write succeeds.

## 7. Test Evidence to Capture
- Spark startup and version output.
- Orders CSV row count and schema output.
- Successful Parquet write test after the Windows configuration is fixed.
- Batch 1 and Batch 2 incremental-processing summaries.
- Small-file baseline and optimized file counts.
- Output from validation checks 5–8.

## 8. Final Test Summary
Environment startup and source-read checks have passed. Parquet writing is blocked by the current Windows Hadoop configuration. Incremental processing, small-file optimization, and the four assigned validation checks remain pending until implementation and execution are complete. Update this report with actual measured results before final submission.
