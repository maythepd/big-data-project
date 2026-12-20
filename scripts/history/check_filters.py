from streamlit.testing.v1 import AppTest
from urllib.parse import quote
import os,sys
os.environ['MONGODB_URI']='mongodb://'+quote(sys.argv[1],safe='')+'/?directConnection=true'
def page(name):
    return AppTest.from_string(f'from src.dashboard.views.{name} import render\nrender()',default_timeout=60).run()
a=page("compare")
assert not a.exception and len(a.metric)==4
initial=[m.value for m in a.metric]
a.toggle[0].set_value(False).run()
assert not a.exception and [m.value for m in a.metric]==initial
a.radio[0].set_value("us").run()
assert a.session_state['std']=='us' and any('US EPA' in x.value for x in a.subheader)
assert a.radio[0].value=='us'
a.radio[0].set_value("vn").run()
assert a.session_state['std']=='vn'
a.multiselect[0].set_value(a.multiselect[0].value[:1]).run()
assert len(a.dataframe[0].value)==1
a.date_input[0].set_value((a.date_input[0].value[0],)*2).run()
assert not a.exception and not a.toggle
print('PASS comparison: smoothing, standards, single station, one day')
a=page('live')
a.selectbox[0].select_index(len(a.selectbox[0].options)-1).run()
assert a.dataframe[0].value['Pollutant'].nunique()==1
print('PASS snapshot table filter')
