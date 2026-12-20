import sys,os,json,subprocess,time
from pathlib import Path
from urllib.parse import quote
from streamlit.testing.v1 import AppTest
from pymongo import MongoClient
import pyarrow as pa
pa.set_cpu_count(1)
pa.set_io_thread_count(1)
sock=Path(sys.argv[1]).resolve(strict=True)
assert sock.is_socket() and __debug__
uri='mongodb://'+quote(str(sock),safe='')+'/?directConnection=true'
os.environ['MONGODB_URI']=uri
from src.common.config import mongo_uri,MONGO_DB
assert mongo_uri()==uri
db=MongoClient(uri)[MONGO_DB]
print('Range',db.dashboard_meta.find_one({'_id':'summaries'}, {'first_month':1,'end_exclusive':1}))
results=[]
for page in 'forecast overview trends compare standards world live pipeline'.split():
 for std in ['vn','us']:
    app=AppTest.from_string(f'from src.dashboard.views.{page} import render\nrender()',default_timeout=90)
    app.session_state['std']=std
    app.run()
    r=dict(page=page,std=std,charts=len(app.get('plotly_chart')),metrics=len(app.metric),tables=len(app.dataframe),alerts=[str(e.value)[:180] for e in [*app.exception,*app.error,*app.warning,*app.info]])
    r['ok']=not (app.exception or app.error) and sum(r[k] for k in ('metrics','tables','charts'))>0
    if page=='forecast' and r['ok']:
        r['ok']=len(app.selectbox[0].options)==42 and app.metric[3].value=='06:00 01/01/2026'
        first=db.ml_warning.find_one({'std':std},sort=[('issued_utc',1)])
        app.selectbox[0].select(first['location_id']).run()
        r['ok']=r['ok'] and not app.exception and any('16:00 15/01/2024' in c.value for c in app.caption)
    print(r,flush=True)
    results.append(r)
    Path('views.json').write_text(json.dumps(results,ensure_ascii=False,indent=2))
    del app
if os.environ.get('HISTORY_BROWSER')=='1':
    subprocess.run([sys.executable,'browser.py'],check=True)
assert all(r['ok'] for r in results)
