from pyspark.sql import SparkSession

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