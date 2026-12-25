
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, countDistinct, sum as spark_sum,
    collect_set, desc, concat_ws
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

PAYMENTS_FILE = PROJECT_ROOT / "data" / "raw" / "payments.csv"
REPORT_DIR = PROJECT_ROOT / "reports" / "validation"


def main():

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCartValidation5")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        REPORT_DIR.mkdir(parents=True, exist_ok=True)

        payments = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(PAYMENTS_FILE))
        )

        print("\nVALIDATION 5: MULTIPLE PAYMENT RECORDS")
        print("=" * 50)

        print("Total payment records:", payments.count())

        multiple_payments = (
            payments.groupBy("order_id")
            .agg(
                count("*").alias("payment_record_count"),
                countDistinct("payment_id").alias("unique_payment_ids"),
                spark_sum("payment_amount").alias("total_payment_amount"),
                concat_ws(", ", collect_set("payment_status")).alias("payment_statuses")
            )
            .filter(col("payment_record_count") > 1)
            .orderBy(desc("payment_record_count"))
        )

        multiple_order_count = multiple_payments.count()

        print("Orders with multiple payment records:", multiple_order_count)

        print("\nMULTIPLE PAYMENT ORDER DETAILS:")
        multiple_payments.show(20, truncate=False)

        duplicate_payment_ids = (
            payments.groupBy("payment_id")
            .count()
            .filter(col("count") > 1)
        )

        print(
            "Payment IDs appearing more than once:",
            duplicate_payment_ids.count()
        )

        output_path = REPORT_DIR / "multiple_payment_orders"

        multiple_payments.coalesce(1).write \
            .mode("overwrite") \
            .option("header", True) \
            .csv(str(output_path))

        print("\nReport saved to:", output_path)

        print("\nEXPECTED TREATMENT:")
        print("1. Do not automatically remove multiple payment records.")
        print("2. Check payment IDs and payment statuses.")
        print("3. Distinguish successful payments from failed or pending attempts.")
        print("4. Reconcile successful payment amounts against the order amount.")
        print("5. Investigate repeated payment IDs as potential duplicates.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
