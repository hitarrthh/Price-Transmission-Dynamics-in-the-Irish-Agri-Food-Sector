
import csv
from pymongo import MongoClient
from datetime import datetime, timezone

client = MongoClient("mongodb://localhost:27017")
db = client["food"]
collection = db["consumer_food_prices_raw"]

file_path = "Datasets/Raw/CPM12.20261203T081249.csv"
start_time = datetime.now(timezone.utc)

try:
    data = []

    with open(file_path, "r", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        for row in reader:
            data.append(row)

    if len(data) == 0:
        raise ValueError("CSV file is empty")

    collection.delete_many({})
    collection.insert_many(data)

    csv_record_count = len(data)
    mongodb_record_count = collection.count_documents({})

    print("CSV records:", csv_record_count)
    print("MongoDB records:", mongodb_record_count)

    if csv_record_count == mongodb_record_count:
        status = "success"
    else:
        status = "failed"

    db.pipeline_runs.insert_one({
        "stage": "extract_cpm12",
        "started_at": start_time,
        "ended_at": datetime.now(timezone.utc),
        "csv_count": csv_record_count,
        "mongo_count": mongodb_record_count,
        "status": status
    })

except Exception as e:
    db.pipeline_runs.insert_one({
        "stage": "extract_cpm12",
        "started_at": start_time,
        "ended_at": datetime.now(timezone.utc),
        "status": "failed",
        "error": str(e)
    })

    print("Error:", e)
    raise

finally:
    client.close()
