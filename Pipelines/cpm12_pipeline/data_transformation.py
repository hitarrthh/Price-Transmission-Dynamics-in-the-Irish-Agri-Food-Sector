from pyspark.sql import SparkSession
from pyspark.sql.functions import min, max
from pyspark.sql.functions import to_date
from pyspark.sql.functions import asc , desc
from pyspark.sql.functions import to_date
from pyspark.sql.functions import trim,when,count



# create spark session
spark = SparkSession.builder \
    .appName("Consumer Food Prices Transformation CPM12") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.13:11.2.0") \
    .getOrCreate()

# Read data from mongodb
df = spark.read \
    .format("mongodb") \
    .option("connection.uri", "mongodb://localhost:27017") \
    .option("database", "food") \
    .option("collection", "consumer_food_prices_raw") \
    .load()

df.show(5, truncate=False)
df.printSchema()

print("Total records: ", df.count())
print("Total columns:", len(df.columns))
print(df.columns)

for column in df.columns:
    null_count = df.filter(df[column].isNull()).count()
    print(column, null_count)

missing_values=df.filter(df["VALUE"] == " ").count()
print("missing_values: " , missing_values)

# check dups
total_records = df.count()
unique_records = df.drop("_id").distinct().count()

duplicate_record_count = total_records - unique_records

print("Duplicate records:", duplicate_record_count)


df.select("STATISTIC").distinct().show()
df.select("STATISTIC Label").distinct().show()
df.select("UNIT").distinct().show()

#check min date and max date 
df.select("TLIST(M1)").summary("min", "max").show()

# MongoDB automatically generates a unique _id for every record, so I dropped that column to check dups
df = df.drop("_id")
df.printSchema()
print("Total columns:", len(df.columns))

df.select("Consumer Item").distinct().show(200, truncate=False)


# Filter data from Jan 2020 to spet 2026
df = df.filter(df["TLIST(M1)"].between("202001", "202609"))
print("Total records:", df.count())
df.select(min("TLIST(M1)"), max("TLIST(M1)")).show()

# remaning the column names
df = df.withColumnRenamed("C02363V03422", "consumer_item_code")
df = df.withColumnRenamed("Consumer Item", "consumer_item")
df = df.withColumnRenamed("Month", "month")
df = df.withColumnRenamed("STATISTIC", "statistic")
df = df.withColumnRenamed("STATISTIC Label", "statistic_label")
df = df.withColumnRenamed("TLIST(M1)", "date")
df = df.withColumnRenamed("UNIT", "currency")
df = df.withColumnRenamed("VALUE", "price")

df.printSchema()

# using proper date format here and the data will be processed monthly wise
df = df.withColumn("date", to_date(df["date"], "yyyyMM"))
df.select("date").show()

df.select("date").distinct().orderBy(asc("date")).show(100)
print("Total months:", df.select("date").distinct().count())

# check missing prices
missing_prices = df.filter(trim(df["price"]) == "").count()
print("missing_prices:", missing_prices)

# Replace empty price values with NULL
df = df.withColumn("price", when(trim(df["price"]) == "", None).otherwise(df["price"]))
print("Missing prices:", df.filter(df["price"].isNull()).count())
df.filter(df["price"].isNull()).count()

# converting price column data type from string to double
df = df.withColumn("price", df["price"].cast("double"))
df.printSchema()

#Dups check in item code
df.groupBy("consumer_item_code", "date").count().filter("count > 1").show()
df.groupBy("consumer_item_code", "consumer_item").count().show(200, truncate=False)


# check which produt has 0 price
prices = df.groupBy("consumer_item_code", "consumer_item").agg(count("price"))
prices.filter("count(price) = 0").show(200, truncate=False)

# check missing month for each product
df.groupBy("consumer_item_code").count().filter("count < 81").show(200)

# check zero or negative prices
df.filter(df["price"] <= 0).show(200, truncate=False)