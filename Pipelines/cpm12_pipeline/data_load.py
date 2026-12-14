import os
import psycopg2
from dotenv import load_dotenv
from pyspark.sql import SparkSession


load_dotenv()


spark = SparkSession.builder \
        .appName("Consumer Food Prices Load") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.5") \
        .getOrCreate()


df = spark.read.parquet("Datasets/Processed/consumer_food_prices")


host = os.getenv("PG_HOST")
port = os.getenv("PG_PORT")
database = os.getenv("PG_DB")
user = os.getenv("PG_USER")
password = os.getenv("PG_PASSWORD")


url = f"jdbc:postgresql://{host}:{port}/{database}"


connection = psycopg2.connect(
    host=host,
    port=port,
    database=database,
    user=user,
    password=password
)


# Remove old records to avoid duplicates
cursor = connection.cursor()
cursor.execute("truncate table consumer_food_prices")
connection.commit()
cursor.close()
connection.close()


# Load data into PostgreSQL
df.write.format("jdbc") \
        .option("url", url) \
        .option("dbtable", "consumer_food_prices") \
        .option("user", user) \
        .option("password", password) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

print("Loaded", df.count(), "rows into consumer_food_prices")

spark.stop()