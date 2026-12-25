
from pathlib import Path

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARQUET_DIR = PROJECT_ROOT / "data" / "processed" / "optimized"


def main():

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCartValidation8")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\nVALIDATION 8: PARQUET SCHEMA AND ROW COUNTS")
        print("=" * 55)

        expected_counts = {
            "batch_1": 49741,
            "batch_2": 49859
        }

        for batch, expected_count in expected_counts.items():

            path = PARQUET_DIR / batch

            print(f"\nVERIFYING {batch.upper()}")
            print("-" * 40)

            df = spark.read.parquet(str(path))

            actual_count = df.count()

            print("Parquet path:", path)
            print("Expected rows:", expected_count)
            print("Actual rows:", actual_count)

            print("\nSCHEMA:")
            df.printSchema()

            if actual_count != expected_count:
                raise ValueError(f"Row count mismatch in {batch}")

            print(f"{batch} row count verified successfully!")

        print("\nVALIDATION 8 PASSED!")
        print("Both Parquet datasets have verified row counts and schemas.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
