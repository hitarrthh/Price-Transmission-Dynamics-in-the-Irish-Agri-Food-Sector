import argparse
import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()

ROOT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_CSV = ROOT_DIR / "Datasets" / "Processed" / "eurostat_clean.csv"
COLUMNS = ['country_code','country_name','category_code','category_name','month_date','month_label','index_2025','index_2020']
ap = argparse.ArgumentParser()
ap.add_argument('--csv',default=str(DEFAULT_CSV))
args = ap.parse_args()

df = pd.read_csv(args.csv,dtype={'country_code':str,'category_code':str,'month_label':str})
df = df[COLUMNS].astype(object).where(df[COLUMNS].notna(),None)
rows = [tuple(r) for r in df.itertuples(index=False,name=None)]

conn = psycopg2.connect(
    host= os.getenv('PG_HOST'),
    port = os.getenv('PG_PORT'),
    dbname = os.getenv('PG_DB'),
    user = os.getenv('PG_USER'),
    password = os.getenv('PG_PASSWORD')
)

with conn,conn.cursor() as cur:
    cur.execute("TRUNCATE hicp_food")          # so running it twice does not duplicate rows
    execute_values(cur, f"INSERT INTO hicp_food ({', '.join(COLUMNS)}) VALUES %s", rows)
conn.close()
print(f"Loaded {len(rows)} rows into hicp_food")
