from pathlib import Path
import os,sys
from datetime import datetime
from urllib.parse import quote
from dotenv import dotenv_values
from pymongo import MongoClient
from itertools import islice
from src.common.config import MONGO_DB
base=Path(os.environ['AIR_QUALITY_WORKSPACE'])
sock=Path(sys.argv[1]).resolve(strict=True)
assert sock.is_socket() and __debug__
uri='mongodb://'+quote(str(sock),safe='')+'/?directConnection=true'
dst=MongoClient(uri,serverSelectionTimeoutMS=10000)[MONGO_DB]
assert not dst.list_collection_names()
secret=dotenv_values(base/'big-data-project/.env')['MONGO_PASSWORD']
src=MongoClient('127.0.0.1',27017,username='airquality',password=secret,authSource='admin',directConnection=True,serverSelectionTimeoutMS=30000)[MONGO_DB]
src.command('ping')
def copy(name,q=None,projection=None,limit=0):
    cur=src[name].find(q or {},projection).batch_size(2000)
    if limit:cur=cur.sort('event_time',-1).limit(limit)
    n=0
    while batch:=list(islice(cur,2000)):
        dst[name].insert_many(batch)
        n+=len(batch)
    print(name,n,flush=True)
for name in 'stations dashboard_meta pipeline_runs pipeline_monthly parameter_status data_versions late_data mongo_backups pm25_monthly locations station_daily_aqi'.split():copy(name)
copy('latest_readings',limit=500)
copy('station_aqi_hourly',projection={k:1 for k in 'meta hour_utc aqi_vn aqi_us pm25_1h pm25_nowcast aqi_vn_main aqi_us_main'.split()})
stations=dst.stations.distinct('_id')
assert stations
copy('station_daily',{'meta.location_id':{'$in':stations}})
copy('station_daily',{'meta.location_id':{'$nin':stations},'meta.parameter':'pm25','date':datetime(2025,1,15),'day_valid':True})
dst.station_daily.create_index([('meta.parameter',1),('date',1)])
src.client.close()
from src.serving import load_ml
run='ml_kaggle_2y_v1'
os.environ['MONGODB_URI']=uri
load_ml.ML=base/'kaggle-aqi/results'/run/'gold/ml'
assert load_ml.mongo_uri()==uri and not dst.ml_metrics.find_one()
sys.argv=['load_ml','--run',run]
load_ml.main()
for std,counts in [('vn',(1008,42,10168,3503,1296)),('us',(1008,42,10660,3655,1374))]:
 for name,n in zip(load_ml.TABLES.values(),counts):
    assert dst[name].count_documents({'std':std,'run_id':run})==n
    assert not set(dst[name].distinct('location_id'))-set(stations)
print('PASS Kaggle counts and station IDs')
