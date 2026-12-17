#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations
import json, os, threading, time, traceback
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
from candle_store import CandleStore, MultiFeed
from scan import analyze_pair

HOST="0.0.0.0"; PORT=int(os.getenv("PORT","10000")); PERIOD=60
DB_PATH=os.getenv("CANDLE_DB","data/candles.db")
TARGETS=["AUDCHF_otc","USDBDT_otc"]; ENGINE="30 SCANNER + 70 CONFIRMATION"
lock=threading.RLock(); feed=None; store=None; feed_started=False
last_processed={}; latest_by_pair={}; history=deque(maxlen=100)
last_error=None; last_scan=0; running=True

def dumps(x): return json.dumps(x,ensure_ascii=False,separators=(",",":"),default=str)

def feed_status():
    if feed is None:return {"connection":"CONNECTING"}
    try:
        s=feed.status()
        if isinstance(s,dict):return s
    except Exception:pass
    return {"connection":"CONNECTED"}

def feed_assets():
    s=feed_status(); raw=s.get("assets") or s.get("pairs") or getattr(feed,"assets",[]) or []
    out=[]
    for x in raw:
        if isinstance(x,dict):x=x.get("symbol") or x.get("asset") or x.get("name")
        if x:out.append(str(x))
    return out

def candles_for(asset):
    for obj in (feed,store):
        getter=getattr(obj,"get_candles",None) if obj else None
        if callable(getter):
            try:
                rows=getter(asset,PERIOD,120)
                if rows is not None:return rows
            except TypeError:
                try:
                    rows=getter(asset=asset,period=PERIOD,limit=120)
                    if rows is not None:return rows
                except Exception:pass
            except Exception:pass
    return []

def candle_ts(c):
    try:
        v=c.get("timestamp",c.get("time",c.get("from",c.get("at")))) if isinstance(c,dict) else c[0]
        v=float(v); return int(v/1000 if v>10_000_000_000 else v)
    except Exception:return None

def latest_ts(asset):
    ts=[candle_ts(x) for x in candles_for(asset)]
    ts=[x for x in ts if x is not None]
    return max(ts) if ts else None

def initialize():
    global feed,store,feed_started,last_error
    with lock:
        if feed_started:return
        try:
            os.makedirs(os.path.dirname(DB_PATH) or ".",exist_ok=True)
            store=CandleStore(DB_PATH)
            # This MultiFeed version starts its receiver thread in its constructor.
            feed=MultiFeed(assets=None,periods=[PERIOD],store=store,
                           wait_instruments=75,verbose=True,retry_seconds=12)
            feed_started=True;last_error=None
        except Exception:last_error=traceback.format_exc()

def save_result(asset,ts):
    global last_scan,last_error
    try:
        r=analyze_pair(asset,feed,period=PERIOD)
        r["scanned_at"]=int(time.time())
        # A signal based on candle bucket ts is valid for the following M1 candle only.
        r["expires_at"]=(r.get("latest_candle_ts") or ts)+120
        with lock:
            latest_by_pair[asset]=r;last_processed[asset]=ts
            last_scan=int(time.time());last_error=None
            if r.get("status") in ("PREVIEW","CONFIRMED"):
                history.appendleft({"time":int(time.time()),"asset":asset,
                    "direction":r.get("direction"),"status":r.get("status"),
                    "confidence":r.get("confidence",0),"latest_candle_ts":ts})
    except Exception:
        with lock:last_error=traceback.format_exc()

def worker():
    global last_error
    while running:
        try:
            s=feed_status(); connection=str(s.get("connection",s.get("state","CONNECTING"))).upper()
            known=feed_assets()
            if feed is not None and connection in ("CONNECTED","READY","ONLINE"):
                for asset in TARGETS:
                    if known and asset not in known:continue
                    ts=latest_ts(asset)
                    if ts is None:continue
                    with lock:old=last_processed.get(asset)
                    if old!=ts:save_result(asset,ts)
            time.sleep(2)
        except Exception:
            with lock:last_error=traceback.format_exc()
            time.sleep(2)

def state():
    s=feed_status(); assets=feed_assets(); now=int(time.time())
    with lock:
        results=[]
        for asset in TARGETS:
            r=latest_by_pair.get(asset)
            if r:
                r=dict(r)
                if now>=int(r.get("expires_at") or 0):
                    r.update(status="WAIT",direction="WAIT",signal="WAIT",confidence=0,
                             reason="Previous M1 signal expired; waiting for a new candle")
            else:
                r={"asset":asset,"pair":asset,"status":"WAIT","direction":"WAIT","signal":"WAIT",
                   "confidence":0,"candles":0,"required_candles":8,
                   "reason":"Waiting for completed M1 candle"}
            results.append(r)
        sig=[x for x in results if x["status"]=="CONFIRMED"]
        prev=[x for x in results if x["status"]=="PREVIEW"]
        return {"running":running,"busy":False,"connection":s.get("connection",s.get("state","CONNECTING")),
            "timeframe":"M1","engine":ENGINE,"sensor_count":100,"scanner_count":30,
            "confirmation_count":70,"pairs":assets,"pair_count":len(assets),"target_pairs":TARGETS,
            "target_available":{p:(not assets or p in assets) for p in TARGETS},
            "ticks":s.get("ticks",s.get("tick_count",0)),"candles":s.get("candles",s.get("candle_count",0)),
            "scanned":sum(1 for x in latest_by_pair.values() if x.get("latest_candle_ts")),
            "ready":len(sig),"previews":len(prev),"waiting":sum(x["status"]=="WAIT" for x in results),
            "results":results,"signals":sig,"previews_list":prev,"history":list(history),
            "latest":results[0] if results else None,"last_scan":last_scan,
            "last_processed_candle":dict(last_processed),"last_error":last_error,
            "server_time":now,"m1_timer_remaining":60-(now%60),"timer_period":60}

HTML = r'''<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>QX QUANT M1 OTC</title>
<style>
:root{color-scheme:dark;--bg:#080d18;--panel:#111b2d;--line:#263650;--muted:#9eacc2}
*{box-sizing:border-box}body{margin:0;background:linear-gradient(160deg,#07101f,#101a2b);color:#f5f7fb;font:15px system-ui,Arial}
main{max-width:900px;margin:auto;padding:14px}.head{text-align:center;padding:12px}.head h1{margin:0;font-size:27px}
.sub,.status,.mini,.note{color:var(--muted)}.sub,.mini,.status{font-size:12px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:14px;margin:12px 0}
.row{display:flex;gap:10px;align-items:center;justify-content:space-between;flex-wrap:wrap}
select,button{border:1px solid var(--line);border-radius:11px;padding:12px;background:#0b1424;color:white;font-size:15px}
button{background:#1b5fc8;border:0;font-weight:800}.timer{font-size:34px;font-weight:900;font-variant-numeric:tabular-nums}
.signal{font-size:clamp(60px,15vw,100px);font-weight:1000;text-align:center;line-height:1.1;margin:12px 0}
.UP,.green{color:#29df91}.DOWN,.red{color:#ff6677}.WAIT,.yellow{color:#f6c65c}
.meta{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}.metric{background:#0a1425;border:1px solid #24334b;border-radius:12px;padding:10px;text-align:center}
.metric b{display:block;font-size:19px}.metric small{color:var(--muted)}.paircard{margin-top:9px;padding:12px;border-radius:12px;background:#0b1526;border:1px solid var(--line)}
.direction{font-size:28px;font-weight:950}table{width:100%;border-collapse:collapse;font-size:13px}td,th{text-align:left;padding:8px;border-bottom:1px solid var(--line)}
th,.note{color:var(--muted)}.note{font-size:11px;line-height:1.5}
@media(max-width:480px){main{padding:9px}.panel{padding:11px}.metric b{font-size:16px}}
</style></head><body><main>
<div class="head"><h1>QX QUANT</h1><div class="sub">30 SCANNER + 70 CONFIRMATION • OTC M1</div></div>
<section class="panel"><div class="row"><div><div class="status">MARKET CONNECTION</div><b id="connection">CONNECTING</b></div>
<div style="text-align:right"><div class="status">NEXT M1 CLOSE</div><div class="timer" id="timer">00:--</div></div></div></section>
<section class="panel"><div class="row"><label for="pair">Select pair</label>
<select id="pair"><option value="AUDCHF_otc">AUD/CHF OTC</option><option value="USDBDT_otc">USD/BDT OTC</option></select>
<button onclick="analyzeNow()">⭐ START / GENERATE</button></div>
<div id="mainSignal" class="signal WAIT">WAIT</div><div id="reason" class="status" style="text-align:center">Waiting for completed M1 candle</div>
<div class="meta" style="margin-top:13px"><div class="metric"><b id="confidence">0%</b><small>Confidence</small></div>
<div class="metric"><b id="candles">0/8</b><small>Candles</small></div><div class="metric"><b id="status">WAIT</b><small>Status</small></div></div>
<div class="row" style="margin-top:12px"><span class="mini">Scanner <b id="scannerVotes">0 UP / 0 DOWN</b></span>
<span class="mini">Confirm <b id="confirmVotes">0 UP / 0 DOWN</b></span></div></section>
<section class="panel"><b>PAIR SIGNALS</b><div id="pairCards"></div></section>
<section class="panel"><b>RECENT SIGNAL HISTORY</b><div style="overflow:auto"><table><thead><tr><th>Pair</th><th>Signal</th><th>Type</th><th>Confidence</th></tr></thead><tbody id="history"></tbody></table></div></section>
<section class="panel"><b>ENGINE STATUS</b><div class="row"><span class="mini">Last scan</span><span class="mini" id="lastScan">—</span></div>
<div class="row"><span class="mini">Target feed</span><span class="mini" id="targetStatus">—</span></div><div class="note" id="error"></div></section>
<div class="note" style="text-align:center;padding:8px">Signal-only technical analysis. No broker login or auto trading. PREVIEW is preliminary; CONFIRMED is not a guarantee.</div>
</main><script>
let data=null,serverTime=0,pollAt=Date.now();
const $=id=>document.getElementById(id);
function result(){return (data?.results||[]).find(x=>x.asset===$('pair').value)||{}}
function render(){
 if(!data)return;let r=result(),d=['CONFIRMED','PREVIEW'].includes(r.status)?r.direction:'WAIT';
 $('mainSignal').textContent=d;$('mainSignal').className='signal '+d;
 $('reason').textContent=r.reason||'Waiting for completed M1 candle';
 $('confidence').textContent=(r.confidence||0)+'%';$('candles').textContent=(r.candles||0)+'/'+(r.required_candles||8);
 $('status').textContent=r.status||'WAIT';$('scannerVotes').textContent=(r.scanner_up||0)+' UP / '+(r.scanner_down||0)+' DOWN';
 $('confirmVotes').textContent=(r.confirmation_up||0)+' UP / '+(r.confirmation_down||0)+' DOWN';
 $('connection').textContent=String(data.connection||'CONNECTING').toUpperCase();
 $('lastScan').textContent=data.last_scan?new Date(data.last_scan*1000).toLocaleTimeString():'—';
 $('targetStatus').textContent=(data.target_available?.AUDCHF_otc?'AUDCHF ✓':'AUDCHF —')+' | '+(data.target_available?.USDBDT_otc?'USDBDT ✓':'USDBDT —');
 $('error').textContent=data.last_error||'';
 $('pairCards').innerHTML=(data.results||[]).map(x=>{let v=['CONFIRMED','PREVIEW'].includes(x.status)?x.direction:'WAIT';
 let nm=x.asset==='AUDCHF_otc'?'AUD/CHF OTC':'USD/BDT OTC';
 return `<div class="paircard"><div class="row"><b>${nm}</b><span class="direction ${v}">${v}</span></div><div class="mini">${x.status||'WAIT'} • ${x.confidence||0}% • ${x.candles||0} candles</div></div>`}).join('');
 let h=data.history||[];$('history').innerHTML=h.length?h.slice(0,20).map(x=>`<tr><td>${x.asset==='AUDCHF_otc'?'AUD/CHF':'USD/BDT'}</td><td>${x.direction}</td><td>${x.status}</td><td>${x.confidence}%</td></tr>`).join(''):'<tr><td colspan="4">No new signals yet</td></tr>';
}
function timer(){if(!data)return;let now=serverTime+Math.floor((Date.now()-pollAt)/1000);let left=60-(now%60);if(left===60)left=0;$('timer').textContent='00:'+String(left).padStart(2,'0')}
async function poll(){try{let r=await fetch('/api/state',{cache:'no-store'});data=await r.json();serverTime=Number(data.server_time||Date.now()/1000);pollAt=Date.now();render();timer()}catch(e){$('connection').textContent='CONNECTION ERROR'}}
async function analyzeNow(){ $('reason').textContent='Checking latest completed candle…';try{let r=await fetch('/api/analyze?asset='+encodeURIComponent($('pair').value),{method:'POST'});let x=await r.json();$('reason').textContent=x.message||x.reason||x.error||'Analysis requested';await poll()}catch(e){$('reason').textContent='Request failed'}}
$('pair').addEventListener('change',render);poll();setInterval(poll,2000);setInterval(timer,250);
</script></body></html>'''

class Handler(BaseHTTPRequestHandler):
    def send_body(self,code,body,ctype="application/json; charset=utf-8"):
        raw=body.encode("utf-8");self.send_response(code);self.send_header("Content-Type",ctype)
        self.send_header("Content-Length",str(len(raw)));self.send_header("Cache-Control","no-store")
        self.end_headers();self.wfile.write(raw)
    def do_GET(self):
        path=urlparse(self.path).path
        if path=="/":return self.send_body(200,HTML,"text/html; charset=utf-8")
        if path in ("/health","/healthz"):return self.send_body(200,dumps({"ok":True,"running":running}))
        if path=="/api/state":return self.send_body(200,dumps(state()))
        return self.send_body(404,dumps({"error":"Not found"}))
    def do_POST(self):
        path=urlparse(self.path).path
        if path!="/api/analyze":return self.send_body(404,dumps({"error":"Not found"}))
        asset=(parse_qs(urlparse(self.path).query).get("asset") or [TARGETS[0]])[0]
        if asset not in TARGETS:return self.send_body(400,dumps({"ok":False,"error":"Unsupported pair"}))
        ts=latest_ts(asset)
        if ts is None:return self.send_body(200,dumps({"ok":False,"message":"No candle data yet"}))
        with lock:old=last_processed.get(asset)
        if old==ts:return self.send_body(200,dumps({"ok":True,"message":"Ei M1 candle already scan hoyeche. Notun completed candle ashle signal update hobe."}))
        try:
            r=analyze_pair(asset,feed,period=PERIOD);r["scanned_at"]=int(time.time());r["expires_at"]=(r.get("latest_candle_ts") or ts)+120
            with lock:
                latest_by_pair[asset]=r;last_processed[asset]=ts
                if r.get("status") in ("PREVIEW","CONFIRMED"):history.appendleft({"time":int(time.time()),"asset":asset,"direction":r.get("direction"),"status":r.get("status"),"confidence":r.get("confidence",0)})
            return self.send_body(200,dumps({"ok":True,**r}))
        except Exception as e:return self.send_body(500,dumps({"ok":False,"error":str(e)}))
    def log_message(self,fmt,*args):print("[HTTP]",fmt%args)

def main():
    initialize()
    threading.Thread(target=worker,daemon=True,name="qx-signal-worker").start()
    server=ThreadingHTTPServer((HOST,PORT),Handler)
    print(f"QX QUANT M1 DASHBOARD STARTED ON PORT {PORT}")
    server.serve_forever()

if __name__=="__main__":main()