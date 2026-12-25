
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, desc
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ORDERS_FILE = PROJECT_ROOT / "data" / "raw" / "orders.csv"
REPORT_DIR = PROJECT_ROOT / "reports" / "validation"


def main():

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCartValidation7")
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
            .csv(str(ORDERS_FILE))
        )

        orders.createOrReplaceTempView("orders")

        print("\nVALIDATION 7: RANKING VERIFICATION")
        print("=" * 50)

        # DataFrame API: Top products
        df_products = (
            orders.groupBy("product_id")
            .agg(spark_sum("quantity").alias("total_quantity"))
            .orderBy(desc("total_quantity"), col("product_id"))
            .limit(10)
        )

        # Spark SQL: Top products
        sql_products = spark.sql("""
            SELECT product_id,
                   SUM(quantity) AS total_quantity
            FROM orders
            GROUP BY product_id
            ORDER BY total_quantity DESC, product_id
            LIMIT 10
        """)

        # DataFrame API: Top customers
        df_customers = (
            orders.groupBy("customer_id")
            .agg(spark_sum("quantity").alias("total_quantity"))
            .orderBy(desc("total_quantity"), col("customer_id"))
            .limit(10)
        )

        # Spark SQL: Top customers
        sql_customers = spark.sql("""
            SELECT customer_id,
                   SUM(quantity) AS total_quantity
            FROM orders
            GROUP BY customer_id
            ORDER BY total_quantity DESC, customer_id
            LIMIT 10
        """)

        products_match = (
            df_products.collect() == sql_products.collect()
        )

        customers_match = (
            df_customers.collect() == sql_customers.collect()
        )

        print("\nTOP 10 PRODUCTS - DATAFRAME API")
        df_products.show(truncate=False)

        print("\nTOP 10 PRODUCTS - SPARK SQL")
        sql_products.show(truncate=False)

        print("\nTOP 10 CUSTOMERS - DATAFRAME API")
        df_customers.show(truncate=False)

        print("\nTOP 10 CUSTOMERS - SPARK SQL")
        sql_customers.show(truncate=False)

        print("\nINDEPENDENT AGGREGATION RESULTS")
        print("Product rankings match:", products_match)
        print("Customer rankings match:", customers_match)

        if not products_match or not customers_match:
            raise ValueError("Ranking verification failed!")

        df_products.coalesce(1).write.mode("overwrite") \
            .option("header", True) \
            .csv(str(REPORT_DIR / "top_10_products"))

        df_customers.coalesce(1).write.mode("overwrite") \
            .option("header", True) \
            .csv(str(REPORT_DIR / "top_10_customers"))

        print("\nVALIDATION 7 PASSED!")
        print("Ranking reports saved successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
