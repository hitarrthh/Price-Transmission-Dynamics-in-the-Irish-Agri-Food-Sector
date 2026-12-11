import argparse
import logging
import os
import sys
from datetime import datetime,timezone
import numpy as np
import pandas as pd
from pymongo import MongoClient
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()

MONGODB_URL = os.getenv('MONGODB_URL')
ROOT_DIR = Path(__file__).resolve().parents[2]
MONGO_DB = 'food'
SRC_COLLECTION = 'hicp_food_monthly'
BASE_YEAR = 2020
BASE_MODE='avg'
EXPECTED_MONTHS=81
EXPECTED_COUNTRIES = {'IE','BE','DE','FR'}
EXPECTED_CATEGORIES = {"CP011", "CP0111", "CP0112", "CP0113", "CP0114", "CP0115",
                       "CP0116", "CP0117", "CP0118", "CP0119", "CP012"}
AGGREGATES = {'EU27_2020'}
SERIES_KEY = ["country_code", "category_code"]

FINAL_COLS = ['country_code','country_name','is_aggregate','category_code','category_name','month_date','month_label','index_2025','index_2020']
log = logging.getLogger("transform_eurostat")

class RunLog:
    def __init__(self,db):
        self.db = db
        self.checks = []
        self.run_id = None
        if db is not None:
            self.run_id = db.pipeline_runs.insert_one(
                {
                    'stage':'transform_eurostat',
                    'started_at': datetime.now(timezone.utc),
                    'status':'running'
                }
            ).inserted_id

    def check(self,name,passed,detail=""):
            self.checks.append({'check':name,'status':bool(passed),'detail':str(detail)})

            (log.info if passed else log.error)("%s %s %s", "PASS" if passed else "FAIL", name, detail)

            if not passed:
                raise ValueError(f'Check Failed: {name}, {detail}')
        
    def finish(self,status,**extra):
            if self.db is None:
                return
            self.db.data_quality_log.insert_one(
                {
                    'dataset':'eurostat_hicp',
                    'stage':'transform',
                    'run_id':self.run_id,
                    'logging_at':datetime.now(timezone.utc),
                    'checks':self.checks
                }
            )

            self.db.pipeline_runs.update_one(
                {'_id':self.run_id},
                {'$set':{'status': status,'ended_at':datetime.now(timezone.utc),**extra}
                }
            )

def read_from_mongo(db):
    rows = []
    for doc in db[SRC_COLLECTION].find({},{'_id':0}):
        for rec in doc['records']:
            rows.append({
                'month':doc['month'],
                'base':doc['base'],
                **rec
            })
    return pd.DataFrame(rows)

def validate_shape(df,rl):
    rl.check('row_count',len(df) == EXPECTED_MONTHS*len(EXPECTED_COUNTRIES)*len(EXPECTED_CATEGORIES),f"{len(df)} rows")
    rl.check('month_count', EXPECTED_MONTHS == df['month'].nunique(),f'{df['month'].nunique()} Months')
    rl.check('countries',EXPECTED_COUNTRIES == set(df['country_code']),f'{df['country_code'].unique()} Countries')
    rl.check('categories',EXPECTED_CATEGORIES == set(df['category_code']), f'{ df['category_code'].unique() } Categories'  )
    rl.check('no_duplicates',not df.duplicated(['month','country_code','category_code']).any())
    rl.check('no_nulls',not df[['month','country_code','category_code','index_value']].isna().any().any())
    rl.check('single_base',set(df['base']) == {'2025=100'}, set(df['base']) )

    full = df.groupby(SERIES_KEY).size()
    rl.check('complete_series', (full == EXPECTED_MONTHS).all(), f'{len(full)} Series')
    
    months = pd.period_range('2020-01',periods = EXPECTED_MONTHS,freq='M').strftime('%Y-%m')
    rl.check('no_month_gaps',set(months) == set(df['month']))

def clean_types_and_names(df):
    out = df.copy()
    out['month_date'] = pd.to_datetime(out['month'],format='%Y-%m')
    for c in ['country_code','country_name','category_code','category_name']:
        out[c] = out[c].astype('string').str.strip()
    out['index_value'] = pd.to_numeric(out['index_value'],errors = 'raise').astype('float64')

    out = out.rename(columns = {'index_value':'index_2025'})
    out = out.drop(columns=['month','base'])

    return out

def rebase(df, rl):
    out = df.copy()
    if BASE_MODE == "avg":
        base_rows = out[out["month_date"].dt.year == BASE_YEAR]
        counts = base_rows.groupby(SERIES_KEY).size()
        rl.check("base_year_complete", (counts == 12).all() and len(counts) == 44,
                 f"{len(counts)} series, months per series {counts.min()}-{counts.max()}")
        bases = base_rows.groupby(SERIES_KEY)["index_2025"].mean()
    elif BASE_MODE == "jan":
        base_rows = out[out["month_date"] == pd.Timestamp(f"{BASE_YEAR}-01-01")]
        rl.check("base_month_present", len(base_rows) == 44, f"{len(base_rows)} series")
        bases = base_rows.set_index(SERIES_KEY)["index_2025"]
    else:
        raise ValueError("BASE_MODE must be 'avg' or 'jan'")
    bases = bases.rename("base_value")
    out = out.join(bases, on=SERIES_KEY)
    out["index_2020"] = out["index_2025"] / out["base_value"] * 100
    return out.drop(columns="base_value"), bases

def build_final_table(df,rl):
    out = df.copy()
    out['is_aggregate'] = out['country_code'].isin(AGGREGATES)
    out['month_label'] = out['month_date'].dt.strftime('%m/%Y')
    out = out[FINAL_COLS].sort_values(['month_date','country_code','category_code']).reset_index(drop = True)

    rl.check('final_columns',list(out.columns) == FINAL_COLS)
    rl.check('final_row_count',len(out) == 3564,f'{len(out)} rows')
    rl.check('final_key_unique', not out.duplicated(['month_date','country_code','category_code']).any())
    rl.check('final_index_check',out['index_2020'].notna().all() and ( out['index_2020'] > 0 ).all())

    return out

def save_csv(final,path=ROOT_DIR / "Datasets" / "Processed" / "eurostat_clean.csv"):
    os.makedirs(os.path.dirname(path),exist_ok=True)
    final.to_csv(path,index=False)
    return path

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    

    
    db = MongoClient(os.getenv("MONGO_URI", MONGODB_URL))[MONGO_DB]
    rl = RunLog(db)

    try:
        raw = read_from_mongo(db)
        validate_shape(raw, rl)
        df = clean_types_and_names(raw)
        df, bases = rebase(df, rl)
        final = build_final_table(df, rl)

        db.rebase_bases.delete_many({})
        db.rebase_bases.insert_many([
            {"country_code": c, "category_code": k, "base_mode": BASE_MODE, "base_year": BASE_YEAR,
             "base_value_2025_index": float(v), "saved_at": datetime.now(timezone.utc)}
            for (c, k), v in bases.items()])

        path = save_csv(final)
        rl.finish("ok", rows=len(final), base_mode=BASE_MODE, output=path)
        log.info("Saved %d rows to %s (base=%s)", len(final), path, BASE_MODE)
    except Exception as e:
        rl.finish("failed", error=str(e))
        log.exception("Transform failed")
        sys.exit(1)


if __name__ == "__main__":
    main()