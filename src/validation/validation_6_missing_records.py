
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
REPORT_DIR = PROJECT_ROOT / "reports" / "validation"


def main():

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCartValidation6")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    try:
        orders = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(RAW_DIR / "orders.csv"))
            .select("order_id")
            .filter(col("order_id").isNotNull())
            .distinct()
        )

        payments = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(RAW_DIR / "payments.csv"))
            .select("order_id")
            .filter(col("order_id").isNotNull())
            .distinct()
        )

        deliveries = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(RAW_DIR / "deliveries.csv"))
            .select("order_id")
            .filter(col("order_id").isNotNull())
            .distinct()
        )

        missing_payments = orders.join(
            payments, on="order_id", how="left_anti"
        )

        missing_deliveries = orders.join(
            deliveries, on="order_id", how="left_anti"
        )

        payment_count = missing_payments.count()
        delivery_count = missing_deliveries.count()

        print("\nVALIDATION 6: PAYMENT AND DELIVERY RECONCILIATION")
        print("=" * 55)

        print("Distinct orders:", orders.count())
        print("Orders missing payment records:", payment_count)
        print("Orders missing delivery records:", delivery_count)

        print("\nSAMPLE ORDERS MISSING PAYMENTS:")
        missing_payments.show(20, truncate=False)

        print("\nSAMPLE ORDERS MISSING DELIVERIES:")
        missing_deliveries.show(20, truncate=False)

        missing_payments.coalesce(1).write.mode("overwrite") \
            .option("header", True) \
            .csv(str(REPORT_DIR / "orders_missing_payments"))

        missing_deliveries.coalesce(1).write.mode("overwrite") \
            .option("header", True) \
            .csv(str(REPORT_DIR / "orders_missing_deliveries"))

        print("\nBoth reconciliation reports saved successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
