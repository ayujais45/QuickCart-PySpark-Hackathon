
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, sha2, concat_ws, coalesce, lit,
    row_number, max as spark_max
)
from pyspark.sql.window import Window


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = PROJECT_ROOT / "data" / "raw" / "orders.csv"
OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "incremental"
CHECKPOINT_DIR = PROJECT_ROOT / "data" / "checkpoints"
REPORT_DIR = PROJECT_ROOT / "reports" / "incremental"

INVALID_DIR = PROJECT_ROOT / "data" / "rejected" / "incremental" / "invalid_dates"
DUPLICATE_DIR = PROJECT_ROOT / "data" / "rejected" / "incremental" / "duplicates"

CUTOFF_DATE = "2025-01-01"


def checkpoint_path(batch):
    return CHECKPOINT_DIR / f"watermark_batch_{batch}.json"


def read_checkpoint(batch):
    path = checkpoint_path(batch)

    if path.exists():
        with open(path, "r") as file:
            return json.load(file).get("last_watermark")

    return None


def save_checkpoint(batch, watermark):
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    checkpoint = {
        "batch": batch,
        "last_watermark": watermark
    }

    with open(checkpoint_path(batch), "w") as file:
        json.dump(checkpoint, file, indent=4)


def main(batch):

    if not INPUT_FILE.exists():
        raise FileNotFoundError(f"Dataset not found: {INPUT_FILE}")

    for folder in [
        OUTPUT_DIR, REPORT_DIR, INVALID_DIR, DUPLICATE_DIR
    ]:
        folder.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCartIncrementalProcessing")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\nQUICKCART INCREMENTAL PROCESSING")
        print("=" * 45)

        source = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(INPUT_FILE))
        )

        total_records = source.count()
        print("Total source records:", total_records)

        parsed = source.withColumn(
            "order_date_parsed",
            to_date(col("order_date"), "yyyy-MM-dd")
        ).cache()

        invalid = parsed.filter(
            col("order_date_parsed").isNull()
        )

        invalid_count = invalid.count()

        if invalid_count > 0:
            invalid.write.mode("overwrite").parquet(str(INVALID_DIR))

        valid = parsed.filter(
            col("order_date_parsed").isNotNull()
        )

        key_columns = [
            "order_id", "order_date", "customer_id",
            "product_id", "quantity", "unit_price",
            "discount", "channel", "city"
        ]

        valid = valid.withColumn(
            "transaction_key",
            sha2(
                concat_ws(
                    "||",
                    *[
                        coalesce(col(c).cast("string"), lit(""))
                        for c in key_columns
                    ]
                ),
                256
            )
        )

        window = Window.partitionBy(
            "transaction_key"
        ).orderBy("order_id")

        ranked = valid.withColumn(
            "duplicate_rank",
            row_number().over(window)
        )

        duplicates = ranked.filter(
            col("duplicate_rank") > 1
        )

        duplicate_count = duplicates.count()

        if duplicate_count > 0:
            duplicates.write.mode("overwrite").parquet(
                str(DUPLICATE_DIR)
            )

        unique_orders = (
            ranked.filter(col("duplicate_rank") == 1)
            .drop("duplicate_rank", "transaction_key")
        )

        if batch == "1":
            batch_data = unique_orders.filter(
                col("order_date_parsed") < lit(CUTOFF_DATE)
            )
        else:
            batch_data = unique_orders.filter(
                col("order_date_parsed") >= lit(CUTOFF_DATE)
            )

        previous_watermark = read_checkpoint(batch)

        print("Selected batch:", batch)
        print("Previous watermark:", previous_watermark or "None")

        if previous_watermark:
            batch_data = batch_data.filter(
                col("order_date_parsed") > lit(previous_watermark)
            )

        batch_data = batch_data.cache()
        new_count = batch_data.count()

        print("New records to process:", new_count)
        print("Invalid date records:", invalid_count)
        print("Duplicate records quarantined:", duplicate_count)

        output_path = OUTPUT_DIR / f"batch_{batch}"

        if new_count > 0:

            batch_data.write.mode("overwrite").parquet(
                str(output_path)
            )

            latest_date = (
                batch_data
                .agg(spark_max("order_date_parsed").alias("latest"))
                .first()["latest"]
            )

            latest_watermark = latest_date.strftime("%Y-%m-%d")

            save_checkpoint(batch, latest_watermark)

            print("\nProcessing completed successfully!")
            print("Updated watermark:", latest_watermark)
            print("Parquet output:", output_path)

        else:
            print("\nNo new records found.")
            print("Existing output and checkpoint remain unchanged.")

        report = {
            "batch": batch,
            "source_records": total_records,
            "new_records_processed": new_count,
            "invalid_date_records": invalid_count,
            "duplicate_records": duplicate_count,
            "previous_watermark": previous_watermark,
            "updated_watermark": (
                read_checkpoint(batch)
            )
        }

        report_file = REPORT_DIR / f"batch_{batch}_report.json"

        with open(report_file, "w") as file:
            json.dump(report, file, indent=4)

        print("Report:", report_file)

        batch_data.unpersist()
        parsed.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch",
        choices=["1", "2"],
        required=True
    )

    args = parser.parse_args()

    main(args.batch)
