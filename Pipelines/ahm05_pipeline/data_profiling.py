import sys
from datetime import datetime, timezone

from pymongo import MongoClient
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, count, countDistinct, when, trim, col, to_date, concat, lit, date_format, min, max, avg, lag, abs, sum as spark_sum, round as spark_round

client = MongoClient("mongodb://localhost:27017/")

db = client["food"]
collection = db["ahm05_raw"]
spark = (
    SparkSession.builder
    .appName("AHM05_Data_Profiling")
    .master("local[2]")
    .config("spark.executorEnv.PYSPARK_PYTHON", sys.executable)
    .config("spark.python.worker.reuse", "true")
    .getOrCreate()
)

records = list(collection.find({}, {"_id": 0}))
df = spark.createDataFrame(records)
print("Spark DataFrame row count:", df.count())
print("Spark DataFrame column count:", len(df.columns))

df.printSchema()

print("\nMissing Values:")
df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
]).show()

duplicate_count = (
    df.groupBy("STATISTIC", "TLIST(M1)", "C02818V03389")
      .count()
      .filter(col("count") > 1)
      .count()
)

print("Duplicate natural keys:", duplicate_count)
print("Earliest month:", df.selectExpr("min(`TLIST(M1)`)").first()[0])
print("Latest month:", df.selectExpr("max(`TLIST(M1)`)").first()[0])

print("Distinct products:", df.select("C02818V03389").distinct().count())


# Check constant columns
for column_name in ["STATISTIC", "Statistic Label", "UNIT"]:
    distinct_values = (
        df.select(column_name)
        .distinct()
        .collect()
    )

    print(f"{column_name}: {[row[0] for row in distinct_values]}")

# Convert TLIST(M1) into a readable month
df = df.withColumn(
    "month_from_code",
    date_format(
        to_date(concat(col("TLIST(M1)"), lit("01")), "yyyyMMdd"),
        "yyyy MMMM"
    )
)
mismatch_count = df.filter(
    col("Month") != col("month_from_code")
).count()

print("Month mismatches:", mismatch_count)

# Count monthly records for each product
product_months = (
    df.groupBy("C02818V03389", "Agricultural Product")
      .agg(countDistinct("TLIST(M1)").alias("month_count"))
      .orderBy("C02818V03389")
)
# Check whether any product has fewer or more than 81 months
incomplete_products = product_months.filter(
    col("month_count") != 81
).count()
print("Products with incomplete monthly coverage:", incomplete_products)

# Count distinct product codes and names
print(
    "Distinct product codes:",
    df.select("C02818V03389").distinct().count()
)

print(
    "Distinct product names:",
    df.select("Agricultural Product").distinct().count()
)

# Check whether one code has multiple product names
code_name_check = (
    df.groupBy("C02818V03389")
      .agg(countDistinct("Agricultural Product").alias("name_count"))
      .filter(col("name_count") > 1)
)

print("Codes with multiple product names:", code_name_check.count())

df = df.withColumn("VALUE", col("VALUE").cast("double"))
df.select(
    min("VALUE").alias("Minimum"),
    max("VALUE").alias("Maximum"),
    avg("VALUE").alias("Average")
).show()

value_quality = df.select(
    spark_sum(
        when(col("VALUE").isNull(), 1).otherwise(0)
    ).alias("null_values"),

    spark_sum(
        when(col("VALUE") == 0, 1).otherwise(0)
    ).alias("zero_values"),

    spark_sum(
        when(col("VALUE") < 0, 1).otherwise(0)
    ).alias("negative_values")
)

value_quality.show()

# Check blank strings in columns
invalid_values = df.filter(
    col("VALUE").isNotNull()
    & (trim(col("VALUE")) != "")
    & col("VALUE").cast("double").isNull()
)
print("Invalid numeric values:", invalid_values.count())


base_year_avg = (
    df.filter(col("TLIST(M1)").startswith("2020"))
      .groupBy("C02818V03389", "Agricultural Product")
      .agg(avg("VALUE").alias("average_2020"))
      .orderBy("C02818V03389")
)

base_year_avg.show(50, truncate=False)

# Define monthly window for each product
window_spec = (
    Window.partitionBy("C02818V03389")
    .orderBy("TLIST(M1)")
)

# Get previous month's value
df = df.withColumn(
    "previous_value",
    lag("VALUE").over(window_spec)
)

# Calculate month-on-month percentage change
df = df.withColumn(
    "mom_pct",
    spark_round(
        ((col("VALUE") - col("previous_value"))
         / col("previous_value")) * 100,
        2
    )
)

# Display 10 largest movements
df.orderBy(abs(col("mom_pct")).desc()).select(
    "C02818V03389",
    "Agricultural Product",
    "TLIST(M1)",
    "VALUE",
    "previous_value",
    "mom_pct"
).show(10, truncate=False)