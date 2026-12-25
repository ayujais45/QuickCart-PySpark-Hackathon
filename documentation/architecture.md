# QuickCart – System Architecture

## Architecture Overview

```mermaid
flowchart TD
    A[Raw E-commerce CSV Sources] --> B[Distributed Data Ingestion]
    B --> C[Data Quality Checks and Cleansing]
    C --> D[Multi-Source Integration]
    D --> E[Advanced Transformations]
    E --> F[Window Functions and Analytics]
    F --> G[Partitioned Storage - Parquet]
    G --> H[Performance Investigation]
    H --> I[Data Reconciliation]
    I --> J[Repeatable Pipeline]
    J --> K[Validation and Reports]

    L[Incremental Batch Input] --> M[Watermark and Checkpoint]
    M --> B
    G --> N[Small-File Optimization]
    N --> K
```

## Source Data
The pipeline reads the following source files from `data/raw/`:
- Orders
- Customers
- Products
- Payments
- Deliveries

## Processing Layers
1. **Ingestion:** Read source CSV files into Spark DataFrames.
2. **Cleansing:** Check missing values, duplicates, invalid values, and apply the supplied data rules.
3. **Integration:** Join related datasets using their business keys.
4. **Transformation:** Derive required business fields and prepare analytical datasets.
5. **Analytics:** Use aggregations and window functions for rankings and other analysis.
6. **Storage:** Write processed results to Parquet, with suitable partitioning.
7. **Performance:** Investigate partition sizing, data skew, and small files.
8. **Reconciliation:** Compare source and processed data and investigate unmatched records.
9. **Repeatable execution:** Run the processing flow consistently and produce run summaries.
10. **Validation:** Verify payment/delivery completeness, rankings, schemas, and row counts.

## Incremental Processing
The assigned incremental demonstration uses `order_date` as the available event-time field. A checkpoint stores the latest processed date. The current design divides the source into two simulated date batches around 2025-01-01. It is not CDC and does not capture every possible late-arriving update.

## Storage Layout
- `data/raw/`: source files.
- `data/batch_2/`: simulated second batch, if materialized separately.
- `data/processed/`: processed outputs.
- `data/rejected/`: rejected or quarantined records.
- `data/curated/`: curated analytical outputs.
- `data/checkpoints/`: incremental-processing checkpoint state.
- `reports/`: quality, reconciliation, performance, validation, and incremental reports.

## Execution Status
Spark local-mode startup and orders CSV reading have been verified. Parquet writing is currently blocked by missing Windows Hadoop configuration (`HADOOP_HOME`/`hadoop.home.dir` and `winutils.exe`). The storage and downstream validation stages should be marked pending until Parquet writes succeed.
