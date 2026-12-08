import json
import os
import sys
import requests
from datetime import datetime,timezone
from pymongo import MongoClient
from dotenv import load_dotenv
load_dotenv()

API = os.getenv("API_KEY")
MONGODB_URL = os.getenv('MONGODB_URL')
COUNTRIES = ['EUR_2020','BE','DE','IE','FR']
CATEGORIES = ['CP011'] + [f'CP011{i}' for i in range(1,10)] + ['CP012']
START,END = '2020-01','2026-09'

db = MongoClient(MONGODB_URL)['food']
run = {
    'stage':'extract_eurostat',
    'started_at':datetime.now(timezone.utc),
    'status':'running'
}
run_id = db.pipeline_runs.insert_one(run).inserted_id

try:
    params = {
        'format':'JSON',
        'lang':'EN',
        'freq':'M',
        'unit':'I25',
        'geo':COUNTRIES,
        'coicop18':CATEGORIES,
        'sinceTimePeriod':START,
        'untilTimePeriod':END
    }

    r = requests.get(API,params=params,timeout=120)
    r.raise_for_status()
    payload = r.json()

    db.eurostat_raw_hicp.insert_one({
        'fetched_at':datetime.now(timezone.utc),
        'request_url':r.url,
        'filters':{'geo':COUNTRIES,'coicop18':CATEGORIES,'unit':'I25','from':START,'to':END},
        'payload':payload
    })

    ids,sizes = payload['id'],payload['size']
    dims = payload['dimension']
    code_at = {d: {pos: code for code, pos in dims[d]["category"]["index"].items()} for d in ids}
    label = {d: dims[d]['category'].get('label',{}) for d in ids}

    by_month,missing_flags = {},0
    for flat,val in payload['value'].items():
        rem,pos = int(flat),[]
        for s in reversed(sizes):
            pos.append(rem % s); rem //= s
        pos.reverse()
        c = {d: code_at[d][p] for d, p in zip(ids, pos)}
        if val is None:
            missing_flags+=1
            continue

        by_month.setdefault(c['time'],[]).append({
            'country_code':c['geo'], 
            'country_name':label['geo'].get(c['geo']),
            'category_code':c['coicop18'],
            'category_name':label["coicop18"].get(c["coicop18"]),
            "index_value": val
        })

    coll = db.hicp_food_monthly
    for month in sorted(by_month):
        coll.replace_one({'month':month},  
                         {'month':month,'base':'2025=100','records':by_month[month]},
                         upsert = True
                         )

    n_records = sum(len(v) for v in by_month.values())
    expected = len(COUNTRIES) * len(CATEGORIES) * 81
    db.pipeline_runs.update_one(
        {'_id':run_id},
        {
            '$set': {
                    'status':'ok',
                    'ended_at':datetime.now(timezone.utc),
                    'months':len(by_month),
                    'records':n_records,
                    'expected_reocrds':expected,
                    'null_values':missing_flags,
                    'first_month':min(by_month),
                    'last_month':max(by_month)
            }
        }
    )
    print(f"Months: {len(by_month)} | Records: {n_records} (expected {expected}) | Nulls: {missing_flags}")
    print(f"Range: {min(by_month)} to {max(by_month)}")

except Exception as e:
    db.pipeline_runs.update_one(
        {'_id':run_id},
        {
            '$set': {
                'status':'failed',
                'ended_at':datetime.now(timezone.utc),
                'error':str(e)
                  }
        }
    )
    sys.exit(f"Failed: {e}")
