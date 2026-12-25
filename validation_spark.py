
# ============================================================
# DAY 05: MINIMUM VALIDATION AND SPARK SQL CHECKS
# ============================================================

import os
import sys
from pyspark.sql.functions import (
    col,
    lit,
    when,
    concat_ws,
    coalesce,
    try_to_date,
    sum as spark_sum,
    count
)
# ============================================================
# STEP 1: PYSPARK ENVIRONMENT SETUP
# ============================================================

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["PYTHONPATH"] = r"D:\PythonPackages"

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    when,
    concat_ws,
    coalesce,
    try_to_date,
    sum as spark_sum,
    count
)

# ============================================================
# STEP 2: CREATE SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("Minimum_Validation_Spark_SQL_Checks")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ============================================================
# STEP 3: DEFINE FILE PATHS
# ============================================================

BASE_PATH = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(BASE_PATH, "data")

OUTPUT_PATH = os.path.join(DATA_PATH, "validation_output")
os.makedirs(OUTPUT_PATH, exist_ok=True)

# ============================================================
# STEP 4: LOAD SOURCE DATASETS
# ============================================================

print("\n" + "=" * 60)
print("STEP 1: SOURCE DATA LOADING")
print("=" * 60)

orders = spark.read.csv(
    os.path.join(DATA_PATH, "orders.csv"),
    header=True,
    inferSchema=False
)

customers = spark.read.csv(
    os.path.join(DATA_PATH, "customers.csv"),
    header=True,
    inferSchema=False
)

products = spark.read.csv(
    os.path.join(DATA_PATH, "products.csv"),
    header=True,
    inferSchema=False
)

# Source row counts

source_count = orders.count()
customer_count = customers.count()
product_count = products.count()

print("Source Orders:", source_count)
print("Customer Master Records:", customer_count)
print("Product Master Records:", product_count)

# ============================================================
# STEP 5: DATA TYPE CONVERSION
# ============================================================
# ============================================================
# STEP 5: DATA TYPE CONVERSION
# ============================================================

print("\n" + "=" * 60)
print("STEP 2: DATA TYPE CONVERSION")
print("=" * 60)

# Handle both dd/MM/yyyy and yyyy-MM-dd date formats

orders = orders.withColumn(
    "order_date_parsed",
    coalesce(
        try_to_date(col("order_date"), "dd/MM/yyyy"),
        try_to_date(col("order_date"), "yyyy-MM-dd")
    )
)

# Convert numeric columns safely

orders = (
    orders
    .withColumn("quantity_num", col("quantity").cast("double"))
    .withColumn("unit_price_num", col("unit_price").cast("double"))
    .withColumn("discount_num", col("discount").cast("double"))
)

# Calculate gross sales

orders = orders.withColumn(
    "gross_sales",
    col("quantity_num") * col("unit_price_num")
)

# Calculate net sales

orders = orders.withColumn(
    "net_sales",
    col("gross_sales") - col("discount_num")
)

print("Date and numeric conversions completed.")

orders.select(
    "order_date",
    "order_date_parsed",
    "quantity_num",
    "unit_price_num",
    "discount_num"
).show(10, truncate=False)
# ============================================================
# STEP 6: CLEAN AND REJECTED RECORDS
# ============================================================

print("\n" + "=" * 60)
print("STEP 3: DATA QUALITY VALIDATION")
print("=" * 60)

orders = orders.withColumn(
    "rejection_reason",
    concat_ws(
        "; ",
        when(col("order_id").isNull(), lit("Missing order_id")),
        when(col("customer_id").isNull(), lit("Missing customer_id")),
        when(col("product_id").isNull(), lit("Missing product_id")),
        when(
            col("order_date_parsed").isNull(),
            lit("Missing or invalid order_date")
        ),
        when(
            col("quantity_num").isNull(),
            lit("Missing or invalid quantity")
        ),
        when(
            col("quantity_num") <= 0,
            lit("Quantity must be positive")
        ),
        when(
            col("quantity_num") != col("quantity_num").cast("int"),
            lit("Quantity must be a whole number")
        ),
        when(
            col("unit_price_num").isNull(),
            lit("Missing or invalid unit_price")
        ),
        when(
            col("unit_price_num") <= 0,
            lit("Unit price must be positive")
        ),
        when(
            col("discount_num").isNull(),
            lit("Missing or invalid discount")
        ),
        when(
            col("discount_num") < 0,
            lit("Discount cannot be negative")
        ),
        when(
            col("discount_num") > col("gross_sales"),
            lit("Discount exceeds gross sales")
        )
    )
)

# Split clean and rejected records

clean_orders = orders.filter(
    col("rejection_reason") == ""
)

rejected_orders = orders.filter(
    col("rejection_reason") != ""
)

clean_count = clean_orders.count()
rejected_count = rejected_orders.count()

print("Total Source Rows:", source_count)
print("Clean Rows:", clean_count)
print("Rejected Rows:", rejected_count)

# ============================================================
# STEP 7: DUPLICATE ORDER-LINE BUSINESS KEY CHECK
# ============================================================

print("\n" + "=" * 60)
print("STEP 4: DUPLICATE BUSINESS KEY CHECK")
print("=" * 60)

# Business key:
# order_id + product_id
#
# Assumption: One product should appear only once
# within the same order.

duplicate_keys = (
    clean_orders
    .groupBy("order_id", "product_id")
    .agg(count("*").alias("duplicate_count"))
    .filter(col("duplicate_count") > 1)
)

duplicate_key_count = duplicate_keys.count()

print("Duplicate Business Keys:", duplicate_key_count)

duplicate_keys.show(20, truncate=False)

# Remove duplicate order lines before integration.
# Keep one record for each business key.

deduplicated_orders = clean_orders.dropDuplicates(
    ["order_id", "product_id"]
)

print(
    "Rows After Duplicate Removal:",
    deduplicated_orders.count()
)

# ============================================================
# STEP 8: FIND MISSING CUSTOMER AND PRODUCT REFERENCES
# ============================================================

print("\n" + "=" * 60)
print("STEP 5: MASTER DATA VALIDATION")
print("=" * 60)

customer_master = customers.select(
    "customer_id"
).dropDuplicates()

product_master = products.select(
    "product_id"
).dropDuplicates()

# Find orders with customer IDs absent from customer master

unmatched_customers = deduplicated_orders.join(
    customer_master,
    on="customer_id",
    how="left_anti"
)

# Find orders with product IDs absent from product master

unmatched_products = deduplicated_orders.join(
    product_master,
    on="product_id",
    how="left_anti"
)

unmatched_customer_count = unmatched_customers.count()
unmatched_product_count = unmatched_products.count()

print(
    "Orders with Missing Customer References:",
    unmatched_customer_count
)

print(
    "Orders with Missing Product References:",
    unmatched_product_count
)

print("\nUnmatched Customer Records:")
unmatched_customers.show(10, truncate=False)

print("\nUnmatched Product Records:")
unmatched_products.show(10, truncate=False)

# ============================================================
# STEP 9: INTEGRATE ORDERS WITH MASTER DATA
# ============================================================

print("\n" + "=" * 60)
print("STEP 6: DATA INTEGRATION")
print("=" * 60)

# Keep only orders having matching customer and product IDs

matched_orders = (
    deduplicated_orders
    .join(customer_master, "customer_id", "inner")
    .join(product_master, "product_id", "inner")
)

# Join the actual master data

final_output = (
    matched_orders
    .join(customers, "customer_id", "inner")
    .join(products, "product_id", "inner")
)

final_output_count = final_output.count()

print("Final Output Rows:", final_output_count)

final_output.show(10, truncate=False)

# ============================================================
# STEP 10: COMPARE NET SALES BEFORE AND AFTER INTEGRATION
# ============================================================

print("\n" + "=" * 60)
print("STEP 7: NET SALES RECONCILIATION")
print("=" * 60)

# Sales before integration:
# All clean, deduplicated order lines

sales_before = (
    deduplicated_orders
    .agg(
        spark_sum("net_sales").alias("total_net_sales")
    )
    .first()["total_net_sales"]
)

# Sales after integration:
# Only orders matching customer and product masters

sales_after = (
    final_output
    .agg(
        spark_sum("net_sales").alias("total_net_sales")
    )
    .first()["total_net_sales"]
)

sales_before = sales_before or 0.0
sales_after = sales_after or 0.0

sales_difference = sales_before - sales_after

print("Net Sales Before Integration:", sales_before)
print("Net Sales After Integration:", sales_after)
print("Net Sales Difference:", sales_difference)

# ============================================================
# STEP 11: FINAL VALIDATION SUMMARY
# ============================================================

print("\n" + "=" * 60)
print("FINAL VALIDATION SUMMARY")
print("=" * 60)

print("Source Rows:", source_count)
print("Clean Rows:", clean_count)
print("Rejected Rows:", rejected_count)
print("Duplicate Business Keys:", duplicate_key_count)
print("Unmatched Customer References:", unmatched_customer_count)
print("Unmatched Product References:", unmatched_product_count)
print("Final Output Rows:", final_output_count)

print("\nNet Sales Before Integration:", sales_before)
print("Net Sales After Integration:", sales_after)
print("Net Sales Difference:", sales_difference)

# ============================================================
# STEP 12: SAVE REQUIRED OUTPUTS
# ============================================================

print("\n" + "=" * 60)
print("SAVING VALIDATION OUTPUTS")
print("=" * 60)

def save_csv(dataframe, folder_name):

    output_folder = os.path.join(OUTPUT_PATH, folder_name)

    dataframe.write.mode("overwrite").option(
        "header", True
    ).csv(output_folder)

    print("Saved:", folder_name)

save_csv(clean_orders, "clean_orders")
save_csv(rejected_orders, "rejected_orders")
save_csv(duplicate_keys, "duplicate_business_keys")
save_csv(unmatched_customers, "unmatched_customers")
save_csv(unmatched_products, "unmatched_products")
save_csv(final_output, "final_output")

# ============================================================
# STEP 13: STOP SPARK SESSION
# ============================================================

print("\n" + "=" * 60)
print("MINIMUM VALIDATION COMPLETED SUCCESSFULLY")
print("=" * 60)

spark.stop()