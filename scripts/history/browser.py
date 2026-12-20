from pathlib import Path
import asyncio, json, tempfile, subprocess, time, urllib.request, base64
from tornado.websocket import websocket_connect
chrome=Path.home()/'.cache/ms-playwright/chromium-1140/chrome-linux/chrome'
async def visit(port):
    targets=json.load(urllib.request.urlopen(f'http://127.0.0.1:{port}/json/list'))
    ws=await websocket_connect(next(t['webSocketDebuggerUrl'] for t in targets if t['type']=='page'))
    async def cmd(method,**args):
        await ws.write_message(json.dumps(dict(id=1,method=method,params=args)))
        while True:
            r=json.loads(await ws.read_message())
            if r.get('id')==1:return r['result']
    async def js(expr):
        return (await cmd('Runtime.evaluate',expression=expr,returnByValue=True))['result'].get('value')
    for route,tag in [('','history'),('du-bao','forecast'),('truc-tiep','live-snapshot'),('xu-huong','trends'),('so-sanh','compare'),('chuan-aqi','standards'),('toan-cau','world'),('pipeline','pipeline')]:
        await cmd('Page.navigate',url='http://127.0.0.1:18934/'+route)
        for _ in range(60):
            await asyncio.sleep(1)
            if await js("document.querySelectorAll('.js-plotly-plot').length>0 && !document.querySelector('[data-testid=stSpinner]')"):break
        else:raise ValueError('missing charts '+tag+' '+str(await js("document.body.innerText.slice(0,300)")))
        await asyncio.sleep(2)
        assert not await js("!!document.querySelector('[data-testid=stException]')")
        body=await js("document.body.innerText")
        assert tag!='forecast' or 'Historical forecasts' in body
        assert await js("location.pathname")=="/"+route
        assert await js("document.querySelectorAll('h1').length>0")
        await cmd('Input.dispatchMouseEvent',type='mouseMoved',x=2,y=2)
        shot=await cmd('Page.captureScreenshot',format='png')
        Path(tag+'.png').write_bytes(base64.b64decode(shot['data']))
        print('Browser',tag,len(shot['data']))
    await ws.write_message(json.dumps(dict(id=2,method='Browser.close')))
    await asyncio.sleep(1)
    ws.close()
import sys,os
app=Path(os.environ['PYTHONPATH'])/'src/dashboard/app.py'
with open('streamlit.log','w') as log,tempfile.TemporaryDirectory() as d:
    server=subprocess.Popen([sys.executable,'-m','streamlit','run',str(app),'--server.address=127.0.0.1','--server.port=18934','--server.headless=true','--browser.gatherUsageStats=false'],stdout=log,stderr=log)
    try:
        for _ in range(30):
            if server.poll() is not None:raise RuntimeError('Streamlit stopped')
            try:urllib.request.urlopen('http://127.0.0.1:18934/_stcore/health',timeout=1);break
            except OSError:time.sleep(.3)
        proc=subprocess.Popen([chrome,'--headless=new','--disable-gpu','--disable-background-networking','--remote-debugging-port=0','--user-data-dir='+d,'--window-size=1920,1200','about:blank'],stderr=log)
        try:
            file=Path(d)/'DevToolsActivePort'
            for _ in range(40):
                if file.exists() or proc.poll() is not None:break
                time.sleep(.25)
            asyncio.run(visit(int(file.read_text().splitlines()[0])))
        finally:
            if proc.poll() is None: proc.terminate()
            proc.wait(timeout=10)
    finally:
        server.terminate()
        server.wait(timeout=15)
