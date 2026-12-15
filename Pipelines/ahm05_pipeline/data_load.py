import argparse
import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()
ROOT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_CSV = (ROOT_DIR/ "Datasets"/ "Processed"/ "ahm05_transformed.csv")
TABLE_NAME = "ahm05_clean"
COLUMNS = ["date","code","agricultural_product","value","level","base_2020_avg","index_2020","outlier_flag"]
EXPECTED_ROWS = 3402
EXPECTED_PRODUCTS = 42
EXPECTED_DATES = 81

ap = argparse.ArgumentParser()
ap.add_argument("--csv", default=str(DEFAULT_CSV))
args = ap.parse_args()
df = pd.read_csv(args.csv,dtype={"code": str})
df = df[COLUMNS].astype(object).where(df[COLUMNS].notna(),None)

rows = [tuple(r) for r in df.itertuples(index=False, name=None)]

conn = psycopg2.connect(
    host=os.getenv("PG_HOST"),
    port=os.getenv("PG_PORT"),
    dbname=os.getenv("PG_DB"),
    user=os.getenv("PG_USER"),
    password=os.getenv("PG_PASSWORD")
)

with conn, conn.cursor() as cur:
    cur.execute(f"TRUNCATE TABLE {TABLE_NAME}")
    execute_values(cur, f"INSERT INTO {TABLE_NAME} ({', '.join(COLUMNS)}) VALUES %s", rows)
conn.close()

print(f"Loaded {len(rows)} rows into {TABLE_NAME}")
