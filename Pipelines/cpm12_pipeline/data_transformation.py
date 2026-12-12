from pyspark.sql import SparkSession
from pyspark.sql.functions import min, max, avg
from pyspark.sql.functions import to_date
from pyspark.sql.functions import asc , desc
from pyspark.sql.functions import to_date
from pyspark.sql.functions import trim,when,count,countDistinct,regexp_extract,regexp_replace
from pyspark.sql.functions import lower,expr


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

# check min,max,avg prices
df.groupBy("consumer_item_code","consumer_item").agg(min("price"),max("price"),avg("price")).show()

# Remove products with no available prices
df = df.filter("consumer_item_code not in ('11100', '11750', '10550', '10520', '10360', '11730', '12270', '30700')")

df.show(50,100)
print(df.count())

# check non food items
df.select("consumer_item_code", "consumer_item").distinct().orderBy("consumer_item_code").show(200,100)

# Remove non food items
df = df.filter("consumer_item_code NOT IN ('11790', '30180', '30190', '30400', '30410', '30690', '30720')")

print("Total records:", df.count())
print("Total products:", df.select("consumer_item_code").distinct().count())

# Check remaining missing prices
print("Missing prices:", df.filter(df["price"].isNull()).count())

# Check extra spaces in consumer item names
df.filter("consumer_item != trim(consumer_item)").show(truncate=False)

# Check inconsistent product names
df.select("consumer_item_code", "consumer_item").distinct().groupBy("consumer_item_code").count().filter("count > 1").show()

# Consumer item sorting
df = df.withColumn("consumer_item", trim(df["consumer_item"]))

# Extract product quantity from consumer item
df = df.withColumn("quantity", regexp_extract("consumer_item", r"\d+\.?\d*", 0))

df.select("consumer_item", "quantity").distinct().show(200, 100)

# update missing product quantities
df = df.withColumn("quantity", when(df["consumer_item"].contains("half dozen"), "6").otherwise(df["quantity"]))

df = df.withColumn("quantity", when(df["consumer_item"].contains("½ glass"), "0.5").otherwise(df["quantity"]))

df = df.withColumn("quantity", when(df["quantity"] == "", "1").otherwise(df["quantity"]))

df = df.withColumn("quantity", df["quantity"].cast("double"))
df.show(100,50)

# Extract quantity unit from consumer item
df = df.withColumn("quantity_unit", regexp_extract("consumer_item", r"[\d\s](kg|g|litre|lb|cl|ml|pint|glass)\b", 1))
df.show(100,50)

# Update quantity unit for eggs and tea bags
df = df.withColumn("quantity_unit", when(df["quantity_unit"] == "", "count").otherwise(df["quantity_unit"]))
df.show(100,50)

# Extract product name from consumer item column
df = df.withColumn("consumer_product_name", regexp_replace("consumer_item", r" per .*", ""))
df.show(100,50)

# Extract consumer product name
df = df.withColumn("consumer_product_name", regexp_replace("consumer_item", r" per .*| \(\d.*\)| \d+\.?\d* ?kg$", ""))
df.show(100, 50)


# clean and standardise consumer product names
df = df.withColumn("consumer_product_name", lower(df["consumer_product_name"]))
df = df.withColumn("consumer_product_name", regexp_replace("consumer_product_name", "/", "or"))
df = df.withColumn("consumer_product_name", regexp_replace("consumer_product_name", "'", ""))
df = df.withColumn("consumer_product_name", regexp_replace("consumer_product_name", r"[,()_-]", " "))
df = df.withColumn("consumer_product_name", trim(regexp_replace("consumer_product_name", r"\s+", " ")))

df.select("consumer_item", "consumer_product_name").distinct().show(100, 50)

# Check consumer item codes and product names
df.select("consumer_item_code", "consumer_product_name").distinct().orderBy("consumer_item_code").show(100, 50)



# Create product category based on consumer item code
df = df.withColumn("product_category", expr("""
    CASE
        WHEN consumer_item_code BETWEEN '10020' AND '10190' THEN 'bread and cereals'
        WHEN consumer_item_code BETWEEN '10280' AND '10450' THEN 'meat'
        WHEN consumer_item_code BETWEEN '10530' AND '10590' THEN 'fish'
        WHEN consumer_item_code IN ('10630', '10640', '10680', '10750') THEN 'dairy'
        WHEN consumer_item_code IN ('10730', '10740') THEN 'eggs'
        WHEN consumer_item_code IN ('10840', '10850') THEN 'fruits'
        WHEN consumer_item_code BETWEEN '10910' AND '11095' THEN 'vegetables'
        WHEN consumer_item_code BETWEEN '11150' AND '11180' THEN 'sugar and preserves'
        WHEN consumer_item_code IN ('11570', '11640') THEN 'non alcoholic beverages'
        WHEN consumer_item_code BETWEEN '11680' AND '12250' THEN 'alcoholic beverages'
        ELSE 'unclassified'
    END
"""))

df.select("consumer_item_code", "consumer_product_name", "product_category").distinct().orderBy("consumer_item_code").show(100, 50)

# check product categories
df.groupBy("product_category").count().show()
print("Total records:", df.count())

df.printSchema()

# Drop the original consumer item column
df = df.drop("consumer_item")

# Create temp view for Spark SQL
df.createOrReplaceTempView("consumer_food_prices")