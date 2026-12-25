
from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_DIR = PROJECT_ROOT / "data" / "processed" / "incremental"
OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "optimized"

TARGET_FILES = 4


def main():

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCartSmallFileOptimization")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\nQUICKCART SMALL FILE OPTIMIZATION")
        print("=" * 45)

        for batch in ["batch_1", "batch_2"]:

            input_path = INPUT_DIR / batch
            output_path = OUTPUT_DIR / batch

            print(f"\nProcessing {batch}")

            df = spark.read.parquet(str(input_path))

            original_count = df.count()
            original_files = len(
                list(input_path.glob("*.parquet"))
            )

            print("Original records:", original_count)
            print("Original Parquet files:", original_files)

            optimized_df = df.coalesce(TARGET_FILES)

            optimized_df.write.mode("overwrite").parquet(
                str(output_path)
            )

            verified_df = spark.read.parquet(str(output_path))

            optimized_count = verified_df.count()
            optimized_files = len(
                list(output_path.glob("*.parquet"))
            )

            print("Optimized records:", optimized_count)
            print("Optimized Parquet files:", optimized_files)

            if original_count != optimized_count:
                raise ValueError(
                    f"Record count mismatch in {batch}"
                )

            print(f"{batch} optimization successful!")

        print("\nALL BATCHES OPTIMIZED SUCCESSFULLY!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
