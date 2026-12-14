from pymongo import MongoClient
from datetime import datetime, timezone
import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, trim,when,count,countDistinct,to_date,concat,lit,length,lag,abs,avg,round as spark_round)
from pyspark.sql.window import Window

MONGO_URL = "mongodb://localhost:27017/"
DATABASE_NAME = "food"
RAW_COLLECTION = "ahm05_raw"
LOG_COLLECTION = "pipeline_runs"
START_MONTH = "202001"
END_MONTH = "202609"
BASE_YEAR = 2020
EXPECTED_ROWS = 3402
EXPECTED_PRODUCTS = 42
EXPECTED_MONTHS_PER_PRODUCT = 81
OUTPUT_DIR = "Datasets/Processed"
OUTPUT_FILE = "ahm05_transformed.csv"
spark = (
    SparkSession.builder
    .appName("AHM05_Data_Transformation")
    .master("local[2]")
    .config("spark.executorEnv.PYSPARK_PYTHON", sys.executable)
    .config("spark.python.worker.reuse", "true")
    .getOrCreate()
)

def read_raw_data():
    client = MongoClient(MONGO_URL)
    db = client[DATABASE_NAME]
    collection = db[RAW_COLLECTION]
    records = list(collection.find({},{"_id":0}))
    df = spark.createDataFrame(records)
    client.close()
    return df

def log_check(check_name, passed, detail):
    client = MongoClient(MONGO_URL)
    try:
        db = client[DATABASE_NAME]
        collection = db[LOG_COLLECTION]
        status = "pass" if passed else "fail"
        log_record = {
            "check_name": check_name,
            "status": status,
            "detail": detail,
            "timestamp": datetime.now(timezone.utc)
        }
        collection.insert_one(log_record)
    finally:
        client.close()

def validate_raw_data(df):
    
    failures = []


    row_count = df.count()
    passed = row_count == EXPECTED_ROWS
    log_check("row_count", passed, f"Expected {EXPECTED_ROWS}, found {row_count}")
    if not passed:
        failures.append("Row count validation failed")


    product_count = df.select("C02818V03389").distinct().count()
    passed = product_count == EXPECTED_PRODUCTS
    log_check("distinct_products",passed,f"Expected {EXPECTED_PRODUCTS}, found {product_count}")
    if not passed:
        failures.append("Distinct products validation failed")
    
    month_count = df.select("TLIST(M1)").distinct().count()
    passed = month_count == EXPECTED_MONTHS_PER_PRODUCT
    log_check("distinct_months",passed,f"Expected {EXPECTED_MONTHS_PER_PRODUCT}, found {month_count}")
    if not passed:
        failures.append("Distinct months validation failed")

    earliest_month = df.agg({"TLIST(M1)": "min"}).first()[0]
    latest_month = df.agg({"TLIST(M1)": "max"}).first()[0]
    passed = (earliest_month == START_MONTH and latest_month == END_MONTH)
    log_check("date_window", passed, f"Expected {START_MONTH} to {END_MONTH}, "f"found {earliest_month} to {latest_month}")
    if not passed:
        failures.append("Date window validation failed")
    
    duplicate_count = (df.groupBy("STATISTIC", "TLIST(M1)", "C02818V03389").count().filter(col("count") > 1).count())
    passed = duplicate_count == 0
    log_check("duplicate_natural_keys",passed,f"Expected 0 duplicates, found {duplicate_count}")
    if not passed:
        failures.append("Duplicate natural keys found")

    
    key_columns = ["STATISTIC", "TLIST(M1)", "C02818V03389"]
    null_conditions = [count(when(col(c).isNull(), c)).alias(c)for c in key_columns]
    null_results = df.select(null_conditions).first().asDict()
    total_nulls = sum(null_results.values())
    passed = total_nulls == 0
    log_check("null_key_values",passed,f"Expected 0 nulls, found {total_nulls}. Details: {null_results}")
    if not passed:
        failures.append("Null values found in key columns")
    
    
    product_months = (
        df.groupBy("C02818V03389").agg(countDistinct("TLIST(M1)").alias("month_count")))
    incomplete_products = (product_months.filter(col("month_count") != EXPECTED_MONTHS_PER_PRODUCT).count())
    passed = incomplete_products == 0
    log_check("product_month_coverage",passed,
        f"Expected all products to have {EXPECTED_MONTHS_PER_PRODUCT} months. "
        f"Products with incomplete coverage: {incomplete_products}"
    )
    if not passed:
        failures.append("Product monthly coverage validation failed")
    
    if failures:
        raise ValueError(
            "Raw data validation failed: " + "; ".join(failures)
        )
    print("All raw data validation checks passed!")

def clean_data(df):
    df = df.filter((col("TLIST(M1)") >= START_MONTH) & (col("TLIST(M1)") <= END_MONTH))
    df = df.withColumn("date", to_date( concat(col("TLIST(M1)"), lit("01")), "yyyyMMdd"))
    df = df.withColumn("code", when(trim(col("C02818V03389")) == "", None).otherwise(trim(col("C02818V03389"))))
    df = df.withColumn("name", when( trim(col("Agricultural Product")) == "", None).otherwise(trim(col("Agricultural Product"))))
    df = df.withColumn("value", col("VALUE").cast("double"))
    df = df.withColumn("level", length(col("code")))
    df = df.select("date", "code", "name", "value", "level")

    required_columns = ["date", "code", "name", "value"]
    null_counts = df.select([ count(when(col(c).isNull(), c)).alias(c) for c in required_columns]).first().asDict()
    total_nulls = sum(null_counts.values())
    if total_nulls > 0:
        raise ValueError(
            f"Data cleaning failed. NULL values found: {null_counts}"
        )
    print("Data cleaning completed.")
    print("Cleaned row count:", df.count())
    print("Distinct product codes:", df.select("code").distinct().count())
    return df

def calculate_2020_index(df):
    base_year_df = df.filter( col("date").between(lit("2020-01-01").cast("date"), lit("2020-12-31").cast("date")))
    base_averages = (base_year_df.groupBy("code").agg(avg("value").alias("base_2020_avg")))
    df = df.join(base_averages, on="code", how="left")
    df = df.withColumn("index_2020", (col("value") / col("base_2020_avg")) * 100)
    return df

def validate_2020_index(df):

    failures = []

    # 1. Check all 42 products have a base average
    products_with_base = (df.filter(col("base_2020_avg").isNotNull() & (col("base_2020_avg") > 0)).select("code").distinct().count())
    passed = products_with_base == EXPECTED_PRODUCTS
    log_check("base_average_coverage", passed, f"Expected {EXPECTED_PRODUCTS} products, "f"found {products_with_base}")
    if not passed:
        failures.append("Base average coverage validation failed")

    # 2. Check every product has exactly 12 records in 2020
    base_year_counts = (df.filter(col("date").between(lit("2020-01-01").cast("date"),lit("2020-12-31").cast("date"))).groupBy("code").agg(count("*").alias("month_count")))
    invalid_products = (base_year_counts.filter(col("month_count") != 12).count())
    product_count = base_year_counts.select("code").distinct().count()
    passed = (invalid_products == 0 and product_count == EXPECTED_PRODUCTS)
    log_check("base_year_month_coverage", passed, f"Expected 12 records for each of {EXPECTED_PRODUCTS} products." f" Products with incorrect coverage: {invalid_products}")
    if not passed:
        failures.append("2020 monthly coverage validation failed")

    # 3. Check index_2020 contains no NULL or non-positive values
    invalid_index = df.filter(col("index_2020").isNull() | (col("index_2020") <= 0)).count()
    passed = invalid_index == 0
    log_check("index_value_quality", passed, f"Expected 0 NULL or non-positive index values, "f"found {invalid_index}")
    if not passed:
        failures.append("Index value quality validation failed")

    # 4. Check average 2020 index is approximately 100
    yearly_index_avg = (
        df.filter(col("date").between(lit("2020-01-01").cast("date"), lit("2020-12-31").cast("date"))).groupBy("code").agg(avg("index_2020").alias("average_index")))
    tolerance = 0.000001
    incorrect_averages = ( yearly_index_avg.filter(abs(col("average_index") - 100) > tolerance).count())
    passed = (yearly_index_avg.select("code").distinct().count() == EXPECTED_PRODUCTS and incorrect_averages == 0)
    log_check("base_year_index_average", passed, f"Expected average index approximately 100 " f"(tolerance {tolerance}). " f"Products outside tolerance: {incorrect_averages}")
    if not passed:
        failures.append("Base year index average validation failed")

    # Stop pipeline if any validation fails
    if failures:
        raise ValueError(
            "2020 index validation failed: " + "; ".join(failures)
        )

    print("All 2020 index validation checks passed!")

def flag_outliers(df):
    # 1. Define window for each product, ordered by date
    window_spec = (Window.partitionBy("code").orderBy("date"))

    # 2. Get previous month's value
    df = df.withColumn("previous_value", lag("value").over(window_spec))

    # 3. Calculate month-on-month percentage movement
    df = df.withColumn(
        "mom_pct",
        when(
            col("previous_value").isNotNull() &
            (col("previous_value") != 0),
            (
                (col("value") - col("previous_value"))
                / col("previous_value")
            ) * 100
        )
    )

    # 4. Flag movements of at least 50% in either direction
    df = df.withColumn("outlier_flag", when(abs(col("mom_pct")) >= 50, True).otherwise(False))

    # 5. Remove temporary columns
    df = df.drop("previous_value", "mom_pct")

    print("Outlier flagging completed.")
    print(
        "Flagged records:",
        df.filter(col("outlier_flag") == True).count()
    )

    return df

def save_processed_data(df):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    output_path = os.path.join(OUTPUT_DIR, "ahm05_transformed")
    pandas_df = df.toPandas()
    pandas_df["code"] = pandas_df["code"].astype(str).str.zfill(2)
    pandas_df.to_csv(output_path + ".csv", index=False)
    print("Processed dataset saved successfully.")
    print("Output path:", output_path)

if __name__ == "__main__":
    df = read_raw_data()
    validate_raw_data(df)
    cleaned_df = clean_data(df)
    indexed_df = calculate_2020_index(cleaned_df)
    validate_2020_index(indexed_df)
    final_df = flag_outliers(indexed_df)
    save_processed_data(final_df)
