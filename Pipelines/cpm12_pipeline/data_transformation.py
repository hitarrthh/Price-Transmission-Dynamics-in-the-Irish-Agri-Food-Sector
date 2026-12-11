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

df.show(50, truncate=False)
df.printSchema()
