
# ============================================================
# QUICKCART HACKATHON - DAY 05
# A1: SCD TYPE 2 - CUSTOMER HISTORY
# ============================================================

# STEP 1: IMPORT REQUIRED LIBRARIES
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, lit, when, date_sub

# STEP 2: CREATE SPARK SESSION
spark = SparkSession.builder \
    .appName("QuickCart_SCD_Type2") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# STEP 3: LOAD CUSTOMER DATA
customers = spark.read.csv(
    "data/customers.csv",
    header=True,
    inferSchema=True
)

print("================================================")
print("STEP 1: SOURCE CUSTOMER DATA")
print("================================================")

print("Total Customer Records:", customers.count())

customers.show(5, truncate=False)

# STEP 4: CONVERT REGISTRATION DATE
customers = customers.withColumn(
    "registration_date",
    to_date(col("registration_date"), "yyyy-MM-dd")
)

# STEP 5: CREATE INITIAL SCD TYPE 2 HISTORY
customer_history = customers \
    .withColumn(
        "effective_start_date",
        col("registration_date")
    ) \
    .withColumn(
        "effective_end_date",
        to_date(lit("9999-12-31"), "yyyy-MM-dd")
    ) \
    .withColumn(
        "is_current",
        lit(True)
    )

print("================================================")
print("STEP 2: INITIAL CUSTOMER HISTORY")
print("================================================")

print("Initial History Records:", customer_history.count())

customer_history.show(5, truncate=False)


# ============================================================
# STEP 6: SIMULATE CUSTOMER ATTRIBUTE CHANGE
# ============================================================

changed_customer_id = "CUST-000001"

change_date = to_date(
    lit("2026-12-25"),
    "yyyy-MM-dd"
)

# Capture the original customer record before closing it
original_customer_version = customer_history.filter(
    (col("customer_id") == changed_customer_id) &
    (col("is_current") == True)
)

# ============================================================
# STEP 7: CLOSE THE OLD CUSTOMER RECORD
# ============================================================

customer_history = customer_history.withColumn(
    "effective_end_date",
    when(
        (col("customer_id") == changed_customer_id) &
        (col("is_current") == True),
        date_sub(change_date, 1)
    ).otherwise(col("effective_end_date"))
).withColumn(
    "is_current",
    when(
        (col("customer_id") == changed_customer_id) &
        (col("is_current") == True),
        lit(False)
    ).otherwise(col("is_current"))
)

# ============================================================
# STEP 8: CREATE NEW CUSTOMER VERSION
# ============================================================

new_customer_version = original_customer_version \
    .withColumn("city", lit("Hyderabad")) \
    .withColumn("customer_segment", lit("Corporate")) \
    .withColumn("effective_start_date", change_date) \
    .withColumn(
        "effective_end_date",
        to_date(lit("9999-12-31"), "yyyy-MM-dd")
    ) \
    .withColumn("is_current", lit(True))

# ============================================================
# STEP 9: APPEND NEW VERSION TO HISTORY
# ============================================================

customer_history = customer_history.unionByName(
    new_customer_version
)


# STEP 10: VALIDATE FINAL RECORD COUNT
print("================================================")
print("STEP 4: FINAL VALIDATION")
print("================================================")

print("Initial History Records: 5000")
print("Final History Records:", customer_history.count())

# STEP 11: VALIDATE CURRENT CUSTOMER RECORDS
print("================================================")
print("STEP 5: CURRENT CUSTOMER RECORD")
print("================================================")

customer_history.filter(
    (col("customer_id") == changed_customer_id) &
    (col("is_current") == True)
).show(truncate=False)


print("================================================")
print("SCD TYPE 2 PROCESS COMPLETED SUCCESSFULLY")
print("================================================")

# ============================================================
# STEP 12: DISPLAY COMPLETE CUSTOMER HISTORY
# ============================================================

print("================================================")
print("STEP 6: COMPLETE CUSTOMER HISTORY")
print("================================================")

customer_history.filter(
    col("customer_id") == changed_customer_id
).orderBy(
    col("effective_start_date")
).show(truncate=False)

# ============================================================
# STEP 13: VALIDATE SCD TYPE 2
# ============================================================

print("================================================")
print("STEP 7: SCD TYPE 2 VALIDATION")
print("================================================")

# Check historical records
old_version = customer_history.filter(
    (col("customer_id") == changed_customer_id) &
    (col("is_current") == False)
)

print("Old Customer Version Count:", old_version.count())

# Check current records
current_version = customer_history.filter(
    (col("customer_id") == changed_customer_id) &
    (col("is_current") == True)
)

print("Current Customer Version Count:", current_version.count())

# Final record count
print("Total Customer History Records:", customer_history.count())

# ============================================================
# STEP 14: STOP SPARK SESSION
# ============================================================

spark.stop()

print("================================================")
print("SCD TYPE 2 PROCESS COMPLETED SUCCESSFULLY")
print("================================================")