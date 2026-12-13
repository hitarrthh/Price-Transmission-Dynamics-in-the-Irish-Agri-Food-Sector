import csv
import os
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

client = MongoClient("mongodb://localhost:27017/")
db = client["food"]
raw_collection = db["ahm05_raw"]


file_path = "../../Datasets/Raw/AHM05.20261203T081231.csv"
start_time = datetime.now(timezone.utc)

run_id = None
try:
    result = db.pipeline_runs.insert_one({
        "stage": "extract_ahm05",
        "started_at": start_time,
        "status": "running"
    })
    run_id = result.inserted_id 
except Exception as e:
    print(e)
    client.close()
    raise


try:

    data = []
    with open(file_path,"r",encoding="utf-8-sig", newline="") as f:
        reader  = csv.DictReader(f)
        headers = reader.fieldnames
        for row in reader:
            data.append(row)
    raw_collection.create_index(
        [
            ("STATISTIC", 1),
            ("TLIST(M1)", 1),
            ("C02818V03389", 1)
        ],
        unique=True,
        name="ahm05_natural_key"
    )
    if len(data) == 0:
            raise ValueError("CSV file is empty")
    
    print("CSV columns:", len(headers))
    print("CSV records:", len(data))

    natural_keys = [
    (
        row["STATISTIC"],
        row["TLIST(M1)"],
        row["C02818V03389"]
    )
    for row in data
    ]

    distinct_keys = len(set(natural_keys))
    duplicate_key_count = len(data) - distinct_keys
    print(distinct_keys)
    print(duplicate_key_count)

    if duplicate_key_count > 0:
        raise ValueError(
            f"CSV contains {duplicate_key_count} duplicate natural keys."
        )

    operations = []

    for row in data:
        natural_key = {
            "STATISTIC": row["STATISTIC"],
            "TLIST(M1)": row["TLIST(M1)"],
            "C02818V03389": row["C02818V03389"]
        }
        operation = UpdateOne(
            natural_key,
            {"$set": row},
            upsert=True
        )
        operations.append(operation)
    if operations:
        result = raw_collection.bulk_write(
            operations,
            ordered=False
        )
    print("New records inserted:", result.upserted_ids)
    print("Existing records matched:", result.modified_count)
    print("Existing records updated:", result.matched_count)

    statistic_value = data[0]["STATISTIC"]
    mongo_count = raw_collection.count_documents({
        "STATISTIC": statistic_value
    })

    if mongo_count != len(data):
        raise ValueError(
            f"Record count mismatch: CSV has {len(data)} rows, "
            f"MongoDB has {mongo_count} AHM05 records."
        )
    db.pipeline_runs.update_one(
        {"_id": run_id},
        {
            "$set": {
                "ended_at": datetime.now(timezone.utc),
                "status": "success",
                "csv_count": len(data),
                "mongo_count": mongo_count,
                "distinct_keys": distinct_keys,
                "duplicate_key_count": duplicate_key_count,
                "inserted_count": result.upserted_count,
                "matched_count": result.matched_count,
                "updated_count": result.modified_count
            }
        }
    )
except Exception as e:
    if run_id is not None:
        db.pipeline_runs.update_one(
            {"_id": run_id},
            {
                "$set": {
                    "ended_at": datetime.now(timezone.utc),
                    "status": "failed",
                    "error": str(e)
                }
            }
        )

    print("Ingestion failed:", e)
    raise

finally:
     client.close()
