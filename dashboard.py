#!/usr/bin/env python3
import os
import time
import threading
import logging
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed
import scan

PORT = int(os.getenv("PORT", "10000"))
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
PERIOD = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QX_DASHBOARD")

app = Flask(__name__)
store = CandleStore(DB_PATH)
feed = MultiFeed(store=store)

MARKETS = {
    "AUDCHF": ["AUDCHF"],
    "AUDCHF OTC": ["AUDCHF_otc", "AUDCHF-OTC"],
    "USD/BDT OTC": ["USDBDT_otc", "USDBDT-OTC"]
}

lock = threading.RLock()
cache_times = {}
state = {
    "connection": "STARTING",
    "provider": "OTCharts",
    "venue": os.getenv("OTCHARTS_VENUE", "quotex"),
    "feed_error": None,
    "ticks": 0,
    "candles": 0,
    "last_update": None,
    "markets": {}
}

for name in MARKETS:
    state["markets"][name] = {
        "signal": "WAIT",
        "status": "WAIT",
        "confidence": 0,
        "candles": 0,
        "reason": "Waiting for market data"
    }


def clean(value):
    return "".join(c for c in str(value).upper() if c.isalnum())


def find_symbol(assets, aliases):
    wanted = {clean(x) for x in aliases}
    for asset in assets:
        if clean(asset) in wanted:
            return asset
    return None


def market_worker():
    while True:
        try:
            status = feed.get_status()
            assets = store.get_assets()

            with lock:
                state["connection"] = (
                    "CONNECTED" if status["connected"]
                    else "DISCONNECTED"
                )
                state["feed_error"] = status.get("error")
                state["provider"] = status.get("provider")
                state["venue"] = status.get("venue")
                state["ticks"] = store.get_tick_count()
                state["candles"] = store.get_candle_count()

            for market, aliases in MARKETS.items():
                symbol = find_symbol(assets, aliases)

                if not symbol:
                    result = {
                        "signal": "WAIT",
                        "status": "WAIT",
                        "confidence": 0,
                        "candles": 0,
                        "reason": (
                            "Market not found in selected OTCharts venue"
                        )
                    }
                    with lock:
                        state["markets"][market] = result
                    continue

                rows = store.get_candles(
                    symbol,
                    limit=120,
                    period=PERIOD,
                    completed_only=True
                )

                if not rows:
                    result = {
                        "signal": "WAIT",
                        "status": "WAIT",
                        "confidence": 0,
                        "candles": 0,
                        "reason": "No candle data received"
                    }
                else:
                    candle_id = rows[-1]["timestamp"]

                    # Avoid calling all four AI APIs every five seconds.
                    if cache_times.get(market) != candle_id:
                        result = scan.analyze(rows, use_ai=True)
                        cache_times[market] = candle_id
                        result["symbol"] = symbol
                    else:
                        with lock:
                            result = state["markets"].get(market, {})

                with lock:
                    state["markets"][market] = result

            with lock:
                state["last_update"] = int(time.time())

        except Exception:
            log.exception("Dashboard scan loop error")

        time.sleep(5)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/api/state")
def api_state():
    with lock:
        return jsonify(state)


@app.route("/api/generate", methods=["GET", "POST"])
def generate():
    # The worker performs analysis from real stored data.
    # This endpoint never invents a signal.
    with lock:
        return jsonify({
            "success": True,
            "connection": state["connection"],
            "results": state["markets"],
            "message": "Latest available analysis returned"
        })


@app.route("/health")
def health():
    return jsonify({"ok": True, "service": "QX QUOTAX AI ULTRA"})


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUOTAX AI ULTRA</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;padding:15px;background:#07111f;color:#fff;
 font-family:Arial,sans-serif
}
.wrap{max-width:850px;margin:auto}
h1{text-align:center;color:#35d9ff;font-size:25px}
.sub{text-align:center;color:#9db4cb}
.status{
 display:flex;flex-wrap:wrap;justify-content:space-around;
 gap:12px;background:#122238;padding:15px;
 border-radius:12px;margin:16px 0
}
.card{
 background:#122238;border:1px solid #29425e;
 border-radius:15px;padding:17px;margin:13px 0
}
.pair{font-size:19px;font-weight:bold;color:#dcecff}
.signal{
 text-align:center;font-size:42px;font-weight:bold;margin:18px 0
}
.UP{color:#00e6a0}
.DOWN{color:#ff536b}
.WAIT{color:#ffc857}
.info{text-align:center;color:#a9bdd2;font-size:13px;line-height:1.8}
button{
 width:100%;padding:17px;background:#087fdb;
 color:white;border:0;border-radius:12px;
 font-size:18px;font-weight:bold;margin:12px 0
}
button:disabled{opacity:.6}
.error{
 color:#ffb3b3;background:#351d29;
 padding:12px;border-radius:10px;
 font-size:12px;overflow-wrap:anywhere
}
.note{color:#9bb1c8;font-size:12px;line-height:1.6}
.footer{text-align:center;color:#8298ad;font-size:12px;margin:22px 0}
</style>
</head>
<body>
<div class="wrap">
<h1>QX QUOTAX AI ULTRA</h1>
<div class="sub">100 SENSOR HYBRID • M1 • SIGNAL ONLY</div>

<div class="status">
 <div>Feed: <b id="connection">Checking</b></div>
 <div>Ticks: <b id="ticks">0</b></div>
 <div>Candles: <b id="candles">0</b></div>
 <div>Venue: <b id="venue">-</b></div>
</div>

<button id="start" onclick="generate()">⭐ START / GENERATE SIGNAL</button>
<div id="markets"></div>
<div id="feedError"></div>

<div class="note">
Technical analysis and AI opinions are not guarantees.
No automatic trading. Only real received market data is analyzed.
A missing or unavailable market stays WAIT.
</div>
<div class="footer">QX QUOTAX AI ULTRA • M1 SIGNAL DASHBOARD</div>
</div>

<script>
const names=["AUDCHF","AUDCHF OTC","USD/BDT OTC"];

function element(tag,cls,txt){
 const e=document.createElement(tag);
 if(cls)e.className=cls;
 e.textContent=txt||"";
 return e;
}

function draw(data){
 document.getElementById("connection").textContent=data.connection||"-";
 document.getElementById("ticks").textContent=data.ticks??0;
 document.getElementById("candles").textContent=data.candles??0;
 document.getElementById("venue").textContent=data.venue||"-";

 const err=document.getElementById("feedError");
 err.textContent="";
 if(data.feed_error){
   const box=element("div","error","Feed message: "+data.feed_error);
   err.appendChild(box);
 }

 const box=document.getElementById("markets");
 box.innerHTML="";

 names.forEach(name=>{
   const item=(data.markets||{})[name]||{};
   const signal=item.signal||"WAIT";
   const card=element("div","card","");
   card.appendChild(element("div","pair",name));
   card.appendChild(element("div","signal "+signal,signal));
   card.appendChild(element("div","info",
     "Status: "+(item.status||"WAIT")+
     " | Confidence: "+(item.confidence??0)+"%"));
   card.appendChild(element("div","info",
     "Candles: "+(item.candles??0)));
   card.appendChild(element("div","info",
     item.reason||"Waiting for data"));
   if(item.ai_opinions){
     card.appendChild(element("div","info",
       "AI opinions: "+JSON.stringify(item.ai_opinions)));
   }
   box.appendChild(card);
 });
}

async function refresh(){
 try{
   const response=await fetch("/api/state");
   const data=await response.json();
   draw(data);
 }catch(e){
   document.getElementById("connection").textContent="ERROR";
 }
}

async function generate(){
 const button=document.getElementById("start");
 button.disabled=true;
 button.textContent="ANALYZING...";
 try{
   await fetch("/api/generate",{method:"POST"});
   await refresh();
 }catch(e){
   alert("Dashboard request failed. Check Render logs.");
 }finally{
   button.disabled=false;
   button.textContent="⭐ START / GENERATE SIGNAL";
 }
}

refresh();
setInterval(refresh,3000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    feed.start(store=store)

    threading.Thread(
        target=market_worker,
        daemon=True,
        name="MarketScanner"
    ).start()

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )