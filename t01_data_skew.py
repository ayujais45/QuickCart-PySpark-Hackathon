
# ============================================================
# T01 - DATA SKEW INVESTIGATION
# Project: Day 05 PySpark
# Dataset: customers.csv and orders.csv
# ============================================================

import os
import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    lit,
    monotonically_increasing_id,
    pmod,
    sum as spark_sum,
    coalesce
)

# ============================================================
# STEP 1: SPARK CONFIGURATION
# ============================================================

os.environ["PYSPARK_PYTHON"] = os.environ.get(
    "PYSPARK_PYTHON", "python"
)

spark = (
    SparkSession.builder
    .appName("T01_Data_Skew_Investigation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ============================================================
# STEP 2: LOAD DATASETS
# ============================================================

base_path = Path(__file__).resolve().parent
data_path = base_path / "data"

customers_path = data_path / "customers.csv"
orders_path = data_path / "orders.csv"

customers = spark.read.csv(
    str(customers_path),
    header=True,
    inferSchema=True
)

orders = spark.read.csv(
    str(orders_path),
    header=True,
    inferSchema=True
)

print("=" * 70)
print("T01 - DATA SKEW INVESTIGATION")
print("=" * 70)

print("\nCUSTOMERS DATA:")
customers.show(5, truncate=False)

print("\nORDERS DATA:")
orders.show(5, truncate=False)

print("\nCUSTOMER SCHEMA:")
customers.printSchema()

print("\nORDER SCHEMA:")
orders.printSchema()

# ============================================================
# STEP 3: IDENTIFY REQUIRED COLUMNS
# ============================================================

def find_column(df, candidates):
    column_map = {
        column.lower().strip(): column
        for column in df.columns
    }

    for candidate in candidates:
        if candidate.lower() in column_map:
            return column_map[candidate.lower()]

    return None


city_col = find_column(
    customers,
    ["city", "customer_city", "location"]
)

customer_id_col = find_column(
    customers,
    ["customer_id", "customerid", "cust_id"]
)

order_customer_id_col = find_column(
    orders,
    ["customer_id", "customerid", "cust_id"]
)

if city_col is None:
    raise ValueError("City column not found in customers.csv")

if customer_id_col is None:
    raise ValueError("Customer ID column not found in customers.csv")

if order_customer_id_col is None:
    raise ValueError("Customer ID column not found in orders.csv")

print("\nIDENTIFIED COLUMNS:")
print("Customer City Column:", city_col)
print("Customer ID Column:", customer_id_col)
print("Order Customer ID Column:", order_customer_id_col)

# ============================================================
# STEP 4: CITY-WISE CUSTOMER DISTRIBUTION
# ============================================================

print("\n" + "=" * 70)
print("STEP 4: CITY-WISE CUSTOMER DISTRIBUTION")
print("=" * 70)

city_distribution = (
    customers
    .groupBy(col(city_col).alias("city"))
    .agg(count("*").alias("customer_count"))
    .orderBy(col("customer_count").desc())
)

city_distribution.show(truncate=False)

# ============================================================
# STEP 5: DATA SKEW IDENTIFICATION
# ============================================================

print("\n" + "=" * 70)
print("STEP 5: DATA SKEW IDENTIFICATION")
print("=" * 70)

total_customers = customers.count()

city_distribution = city_distribution.withColumn(
    "percentage",
    (col("customer_count") / lit(total_customers)) * 100
)

city_distribution.show(truncate=False)

top_city = city_distribution.first()

top_city_name = top_city["city"]
top_city_count = top_city["customer_count"]
top_city_percentage = top_city["percentage"]

city_stats = city_distribution.agg(
    spark_sum("customer_count").alias("total"),
    count("*").alias("city_count")
).collect()[0]

city_count = city_stats["city_count"]

minimum_city_count = city_distribution.agg(
    {"customer_count": "min"}
).collect()[0][0]

maximum_city_count = city_distribution.agg(
    {"customer_count": "max"}
).collect()[0][0]

skew_ratio = (
    maximum_city_count / minimum_city_count
    if minimum_city_count != 0
    else 0
)

print("\nMOST POPULATED CITY:", top_city_name)
print("CUSTOMER COUNT:", top_city_count)
print("PERCENTAGE:", round(top_city_percentage, 2), "%")

print("Minimum City Customer Count:", minimum_city_count)
print("Maximum City Customer Count:", maximum_city_count)
print("Maximum-to-Minimum Ratio:", round(skew_ratio, 2))

if skew_ratio >= 2:
    print("DATA SKEW DETECTED.")
else:
    print("NO STRONG NATURAL DATA SKEW DETECTED.")
    print("City distribution is relatively balanced.")

# ============================================================
# STEP 6: JOIN ORDERS WITH CUSTOMER CITY
# ============================================================

print("\n" + "=" * 70)
print("STEP 6: JOIN ORDERS WITH CUSTOMER DATA")
print("=" * 70)

customer_city = customers.select(
    col(customer_id_col).alias("join_customer_id"),
    col(city_col).alias("customer_city")
)

orders_with_city = orders.join(
    customer_city,
    orders[order_customer_id_col] == customer_city["join_customer_id"],
    "left"
).drop("join_customer_id")

# Replace unmatched customer city values with UNKNOWN
orders_with_city = orders_with_city.withColumn(
    "customer_city",
    coalesce(col("customer_city"), lit("UNKNOWN"))
)

print("\nORDERS WITH CUSTOMER CITY:")
orders_with_city.show(5, truncate=False)

# ============================================================
# STEP 7: BEFORE MITIGATION - NORMAL AGGREGATION
# ============================================================

print("\n" + "=" * 70)
print("STEP 7: BEFORE MITIGATION - NORMAL AGGREGATION")
print("=" * 70)

before_aggregation = (
    orders_with_city
    .groupBy(col("customer_city").alias("city"))
    .agg(count("*").alias("order_count"))
)

before_aggregation.show(truncate=False)

print("\nBEFORE MITIGATION EXECUTION PLAN:")
before_aggregation.explain(mode="formatted")

# ============================================================
# STEP 8: APPLY SALTING TECHNIQUE
# ============================================================

print("\n" + "=" * 70)
print("STEP 8: DATA SKEW MITIGATION USING SALTING")
print("=" * 70)

number_of_salts = 8

salted_orders = orders_with_city.withColumn(
    "salt",
    pmod(
        monotonically_increasing_id(),
        lit(number_of_salts)
    )
)

print("\nSALTED ORDERS:")
salted_orders.select(
    "customer_city", "salt"
).show(10, truncate=False)

# ============================================================
# STEP 9: AFTER MITIGATION - TWO STAGE AGGREGATION
# ============================================================

print("\n" + "=" * 70)
print("STEP 9: AFTER MITIGATION - SALTED AGGREGATION")
print("=" * 70)

# First stage: aggregate by city and salt
partial_aggregation = (
    salted_orders
    .groupBy(
        col("customer_city").alias("city"),
        "salt"
    )
    .agg(count("*").alias("partial_order_count"))
)

print("\nPARTIAL AGGREGATION:")
partial_aggregation.show(truncate=False)

# Second stage: combine partial counts by city
after_aggregation = (
    partial_aggregation
    .groupBy("city")
    .agg(
        spark_sum("partial_order_count").alias("order_count")
    )
)

print("\nFINAL SALTED AGGREGATION:")
after_aggregation.show(truncate=False)

print("\nAFTER MITIGATION EXECUTION PLAN:")
after_aggregation.explain(mode="formatted")

# ============================================================
# STEP 10: BEFORE AND AFTER COMPARISON
# ============================================================

print("\n" + "=" * 70)
print("STEP 10: BEFORE AND AFTER COMPARISON")
print("=" * 70)

before_result = before_aggregation.withColumnRenamed(
    "order_count", "before_count"
)

after_result = after_aggregation.withColumnRenamed(
    "order_count", "after_count"
)

comparison = before_result.join(
    after_result,
    on="city",
    how="full"
)

comparison = comparison.withColumn(
    "before_count",
    coalesce(col("before_count"), lit(0))
).withColumn(
    "after_count",
    coalesce(col("after_count"), lit(0))
)

comparison.show(truncate=False)

# ============================================================
# STEP 11: VALIDATION TESTING
# ============================================================

print("\n" + "=" * 70)
print("STEP 11: VALIDATION TESTING")
print("=" * 70)

before_total = before_aggregation.agg(
    spark_sum("order_count")
).collect()[0][0]

after_total = after_aggregation.agg(
    spark_sum("order_count")
).collect()[0][0]

print("Total Orders Before Mitigation:", before_total)
print("Total Orders After Mitigation:", after_total)

if before_total == after_total:
    print("TEST PASSED: Before and after counts are equal.")
else:
    print("TEST FAILED: Counts are different.")

# Check individual city counts
comparison_check = comparison.filter(
    col("before_count") != col("after_count")
)

if comparison_check.count() == 0:
    print("TEST PASSED: City-wise counts match.")
else:
    print("TEST FAILED: City-wise counts do not match.")
    comparison_check.show(truncate=False)

# ============================================================
# STEP 12: SAVE TESTING EVIDENCE
# ============================================================

print("\n" + "=" * 70)
print("STEP 12: SAVE TESTING EVIDENCE")
print("=" * 70)

output_path = data_path / "t01_output"
output_path.mkdir(parents=True, exist_ok=True)


def save_dataframe_to_csv(df, file_path):
    rows = df.collect()

    with open(
        file_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=df.columns
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(row.asDict())


# Save city distribution
city_distribution_file = output_path / "city_distribution.csv"

save_dataframe_to_csv(
    city_distribution,
    city_distribution_file
)

# Save before and after comparison
comparison_file = output_path / "before_after_comparison.csv"

save_dataframe_to_csv(
    comparison,
    comparison_file
)

print("City Distribution Saved:", city_distribution_file)
print("Before-After Comparison Saved:", comparison_file)

print("\nTESTING EVIDENCE SAVED SUCCESSFULLY")

# ============================================================
# STEP 13: FINAL SUMMARY
# ============================================================

print("\n" + "=" * 70)
print("T01 DATA SKEW INVESTIGATION COMPLETED")
print("=" * 70)

print("Skewed City:", top_city_name)
print("City Customer Count:", top_city_count)
print("City Percentage:", round(top_city_percentage, 2), "%")

print("Salting Technique Applied:", number_of_salts, "salts")

print("Before Total:", before_total)
print("After Total:", after_total)

if before_total == after_total and comparison_check.count() == 0:
    print("FINAL STATUS: SUCCESS")
else:
    print("FINAL STATUS: FAILURE")

spark.stop()
