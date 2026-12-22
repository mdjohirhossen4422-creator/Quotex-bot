#!/usr/bin/env python3
"""Flask mobile dashboard for QX Quant. Signal-only; never places trades."""
import os, time, threading, logging
from flask import Flask, jsonify, render_template_string, request
from candle_store import CandleStore
from market_qx_candles import MultiFeed, VENUE
import scan

PORT=int(os.getenv("PORT","10000"))
DB=os.getenv("CANDLE_DB","data/candles.db")
logging.basicConfig(level=os.getenv("LOG_LEVEL","INFO"),
                    format="%(asctime)s %(levelname)s %(message)s")
log=logging.getLogger("QX_DASH")
app=Flask(__name__)
store=CandleStore(DB)
feed=MultiFeed(store)
lock=threading.RLock()
state={"service":"QX QUANT","connection":"STARTING","venue":VENUE,
       "feed_error":None,"candles":0,"ticks":0,"last_update":None,
       "markets":{},"catalogue":[],"api_keys":{"GEMINI_API_KEY":bool(os.getenv("GEMINI_API_KEY")),
       "GROQ_API_KEY":bool(os.getenv("GROQ_API_KEY")),"MISTRAL_API_KEY":bool(os.getenv("MISTRAL_API_KEY")),
       "OPENROUTER_API_KEY":bool(os.getenv("OPENROUTER_API_KEY")),
       "OTCHARTS_API_KEY":bool(os.getenv("OTCHARTS_API_KEY"))}}

def initialize():
    feed.start()
    for _ in range(30):
        if feed.error or feed.last_update: break
        time.sleep(1)
    with lock:
        state["feed_error"]=feed.error
        state["connection"]="CONNECTED" if feed.last_update else "ERROR" if feed.error else "WAITING"
        state["catalogue"]=feed.symbols
        state["candles"]=store.get_candle_count()
        state["ticks"]=store.get_tick_count()
        for symbol in feed.symbols:
            state["markets"][symbol]={"signal":"WAIT","status":"WAIT","confidence":0,"reason":"Press START to analyze"}
        state["last_update"]=feed.last_update

@app.route("/")
def home(): return render_template_string(HTML)

@app.route("/health")
def health(): return jsonify({"ok":True,"service":"QX QUANT","python":os.sys.version.split()[0]})

@app.route("/api/state")
def api_state():
    with lock:
        state["candles"]=store.get_candle_count(); state["ticks"]=store.get_tick_count()
        state["feed_error"]=feed.error
        state["connection"]="CONNECTED" if feed.last_update else "ERROR" if feed.error else "WAITING"
        state["last_update"]=feed.last_update
        return jsonify(state)

@app.route("/api/generate",methods=["POST"])
def generate():
    body=request.get_json(silent=True) or {}
    symbol=body.get("symbol")
    if symbol and symbol not in feed.symbols: return jsonify({"success":False,"error":"Unknown symbol"}),400
    targets=[symbol] if symbol else feed.symbols
    results={}
    for pair in targets:
        rows=store.get_candles(pair,limit=180,period=60,completed_only=True)
        results[pair]=scan.analyze(rows,market=pair,use_ai=True)
    with lock:
        state["markets"].update(results)
    return jsonify({"success":True,"results":results,"note":"No automatic trades are placed."})

HTML=r"""
<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QUOTEX 100 AI ULTRA</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#07111f;color:#eef6ff;font:15px Arial,sans-serif}
main{max-width:850px;margin:auto;padding:16px}h1{text-align:center;color:#35d9ff;font-size:25px}
.sub{text-align:center;color:#9bb3ca;margin-bottom:16px}.stats,.card{background:#122238;border:1px solid #29425e;border-radius:14px;padding:15px;margin:12px 0}
.stats{display:grid;grid-template-columns:repeat(2,1fr);gap:10px}.muted{color:#a8bed3;font-size:13px}
button,select{width:100%;padding:15px;border:0;border-radius:11px;font-size:16px;margin:8px 0}
button{background:#087fdb;color:white;font-weight:bold}button:disabled{opacity:.55}
.signal{text-align:center;font-size:40px;font-weight:bold;margin:14px}.UP{color:#00e6a0}.DOWN{color:#ff5872}.WAIT{color:#ffc857}
.err{background:#3b2028;color:#ffd1d1;padding:12px;border-radius:10px;overflow-wrap:anywhere}
.ai{font-size:12px;color:#b9cde0;line-height:1.7;overflow-wrap:anywhere}
</style></head><body><main>
<h1>QUOTEX 100 AI ULTRA</h1><div class="sub">100-SENSOR HYBRID • OTC M1 • SIGNAL ONLY</div>
<div class="stats"><div>Feed: <b id="conn">Checking</b></div><div>Venue: <b id="venue">-</b></div>
<div>Candles: <b id="candles">0</b></div><div>Ticks: <b id="ticks">0</b></div></div>
<select id="pair"><option value="">All available markets</option></select>
<button id="go" onclick="generate()">⭐ START / GENERATE SIGNAL</button>
<div id="error"></div><div id="cards"></div>
<p class="muted">AI opinions and technical indicators are not guarantees. No automatic trading. Free OTCharts API keys do not include live streaming; historical candles may be available only within the plan's limits.</p>
</main><script>
let last={};
function node(tag,cls,txt){let x=document.createElement(tag);if(cls)x.className=cls;x.textContent=txt||"";return x}
function draw(d){
 document.getElementById('conn').textContent=d.connection||'-';
 document.getElementById('venue').textContent=d.venue||'-';
 document.getElementById('candles').textContent=d.candles??0;
 document.getElementById('ticks').textContent=d.ticks??0;
 document.getElementById('error').textContent=d.feed_error||'';
 let sel=document.getElementById('pair'), old=sel.value;
 if(sel.options.length===1 && d.catalogue){d.catalogue.forEach(s=>{let o=document.createElement('option');o.value=s;o.textContent=s;sel.appendChild(o)})}
 if(old)sel.value=old;
 let root=document.getElementById('cards');root.innerHTML='';
 Object.entries(d.markets||{}).forEach(([name,v])=>{
  let c=node('section','card','');c.appendChild(node('b','',name));
  c.appendChild(node('div','signal '+(v.signal||'WAIT'),v.signal||'WAIT'));
  c.appendChild(node('div','muted','Status: '+(v.status||'WAIT')+' | Confidence: '+(v.confidence??0)+'%'));
  c.appendChild(node('div','muted','Candles: '+(v.candles??0)+' | Votes: '+(v.sensor_votes||'-')));
  c.appendChild(node('div','muted',v.reason||''));
  if(v.ai_opinions)c.appendChild(node('div','ai','AI: '+v.ai_opinions.map(a=>a.provider+': '+a.status+'/'+a.direction).join(' • ')));
  root.appendChild(c);
 });
}
async function refresh(){try{let r=await fetch('/api/state');draw(await r.json())}catch(e){document.getElementById('conn').textContent='ERROR'}}
async function generate(){
 let b=document.getElementById('go');b.disabled=true;b.textContent='ANALYZING...';
 try{let r=await fetch('/api/generate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({symbol:document.getElementById('pair').value||null})});
 let d=await r.json();if(!r.ok)throw Error(d.error||'Request failed');let s=await (await fetch('/api/state')).json();draw(s);
 }catch(e){document.getElementById('error').textContent=e.message}finally{b.disabled=false;b.textContent='⭐ START / GENERATE SIGNAL'}
}
refresh();setInterval(refresh,5000);
</script></body></html>
"""

if __name__=="__main__":
    threading.Thread(target=initialize,daemon=True,name="FeedInit").start()
    app.run(host="0.0.0.0",port=PORT,debug=False,use_reloader=False)
