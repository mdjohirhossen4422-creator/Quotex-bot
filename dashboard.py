import os
import time
import logging
import threading
from datetime import datetime, timezone

from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore
from scan import analyze_pair
from market_qx_candles import MultiFeed
from biquote_feed import BiQuoteFeed


# ==========================================
# QX QUANT - PREMIUM SIGNAL DASHBOARD
# ==========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QX_QUANT")

app = Flask(__name__)

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

store = CandleStore(DB_PATH)

OTC_PAIRS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc"
]

FOREX_PAIRS = [
    "EURUSD",
    "AUDCHF",
    "GBPUSD",
    "USDJPY"
]

ALL_PAIRS = OTC_PAIRS + FOREX_PAIRS


# ==========================================
# FEED INITIALIZATION
# ==========================================

biquote = BiQuoteFeed(store)

otcfeed = MultiFeed(
    assets=OTC_PAIRS,
    periods=[60],
    store=store
)

feed_lock = threading.Lock()
feeds_started = False


def start_feeds():
    global feeds_started

    with feed_lock:
        if feeds_started:
            return
        feeds_started = True

    try:
        biquote.start()
        log.info("BiQuote Forex feed started")
    except Exception:
        log.exception("BiQuote startup failed")

    try:
        otcfeed.start()
        log.info("OTCFeed worker started")
    except Exception:
        log.exception("OTCFeed startup failed")


# ==========================================
# DATA HELPERS
# ==========================================

def server_time():
    return datetime.now(timezone.utc).isoformat()


def get_age(symbol):
    timestamp = store.latest_timestamp(symbol)

    if timestamp is None:
        return None

    return max(0, int(time.time()) - int(timestamp))


def wait_response(symbol, reason, candles=0, age=None):
    return {
        "symbol": symbol,
        "signal": "WAIT",
        "confidence": 0,
        "candles": candles,
        "age_seconds": age,
        "reason": reason
    }


# ==========================================
# SIGNAL ENGINE
# ==========================================

def analyze_market(symbol):

    if symbol not in ALL_PAIRS:
        return wait_response(symbol, "Invalid market")

    candles = store.get_candles(
        symbol,
        limit=100,
        completed_only=True
    )

    count = len(candles)
    age = get_age(symbol)

    # OTC must never use Forex data.
    if symbol in OTC_PAIRS:

        state = otcfeed.state()
        status = state.get("status", "NOT_STARTED")

        if status == "RATE_LIMITED":
            reason = "OTCFeed daily API limit reached"

        elif status == "AUTH_ERROR":
            reason = "OTCFeed API key error"

        elif status == "PLAN_ERROR":
            reason = "OTCFeed plan restriction"

        elif status == "NOT_STARTED":
            reason = "OTCFeed has not started"

        else:
            reason = (
                "OTCFeed data is delayed 15 minutes. "
                "Live M1 signal unavailable."
            )

        return wait_response(
            symbol, reason, count, age
        )

    # ======================================
    # FOREX LIVE DATA VALIDATION
    # ======================================

    state = biquote.state()

    if state.get("status") != "CONNECTED":
        return wait_response(
            symbol,
            "BiQuote Forex feed not connected",
            count,
            age
        )

    latest_tick = state.get("latest", {}).get(symbol)

    if not latest_tick:
        return wait_response(
            symbol,
            "Waiting for fresh Forex tick",
            count,
            age
        )

    tick_age = int(time.time()) - int(latest_tick["time"])

    if tick_age < 0 or tick_age > 120:
        return wait_response(
            symbol,
            "Forex tick is stale",
            count,
            age
        )

    if count < 13:
        return wait_response(
            symbol,
            "Need 13 completed M1 candles",
            count,
            age
        )

    if age is None or age > 180:
        return wait_response(
            symbol,
            "Completed M1 candle is stale",
            count,
            age
        )

    # ======================================
    # RUN SCANNER
    # ======================================

    try:
        result = analyze_pair(candles)

        signal = result.get("signal", "WAIT")

        if signal not in ("UP", "DOWN"):
            signal = "WAIT"

        return {
            "symbol": symbol,
            "signal": signal,
            "confidence": result.get("confidence") or 0,
            "candles": result.get("candles", count),
            "age_seconds": age,
            "reason": result.get("reason", ""),
            "risk_level": result.get("risk_level", "HIGH"),
            "strength": result.get("strength", "WAIT")
        }

    except Exception as exc:
        log.exception("Analysis failed for %s", symbol)

        return wait_response(
            symbol,
            "Analysis error: " + str(exc),
            count,
            age
        )


# ==========================================
# STAR COMMAND
# ==========================================

@app.post("/api/star")
def star_command():

    body = request.get_json(silent=True) or {}

    symbol = str(body.get("symbol", "")).strip()

    if symbol not in ALL_PAIRS:
        return jsonify({
            "signal": "WAIT",
            "reason": "Invalid market"
        }), 400

    log.info("STAR COMMAND ACTIVATED: %s", symbol)

    result = analyze_market(symbol)

    result["command"] = "STAR_SIGNAL"
    result["generated_at"] = server_time()

    return jsonify(result)


# Compatibility with old Generate Signal button.
@app.post("/api/signal")
def signal_command():

    body = request.get_json(silent=True) or {}

    symbol = str(body.get("symbol", "")).strip()

    if symbol not in ALL_PAIRS:
        return jsonify({"error": "Invalid symbol"}), 400

    return jsonify(analyze_market(symbol))


# ==========================================
# DASHBOARD API
# ==========================================

@app.get("/health")
def health():

    return jsonify({
        "status": "ok",
        "app": "QX QUANT",
        "time": server_time()
    })


@app.get("/api/state")
def api_state():

    results = {}

    for symbol in ALL_PAIRS:
        results[symbol] = analyze_market(symbol)

    return jsonify({
        "app": "QX QUANT",
        "connection": {
            "biquote": biquote.state(),
            "otcfeed": otcfeed.state()
        },
        "total_candles": store.count(),
        "pairs": results,
        "server_time": server_time()
    })


@app.get("/api/candles")
def api_candles():

    symbol = request.args.get("symbol", "").strip()

    if symbol not in ALL_PAIRS:
        return jsonify({"error": "Invalid symbol"}), 400

    try:
        limit = int(request.args.get("limit", 100))
        limit = max(1, min(limit, 500))
    except ValueError:
        return jsonify({"error": "Invalid limit"}), 400

    candles = store.get_candles(
        symbol,
        limit=limit,
        completed_only=True
    )

    return jsonify({
        "symbol": symbol,
        "count": len(candles),
        "age_seconds": get_age(symbol),
        "candles": candles
    })


# ==========================================
# PREMIUM MOBILE DASHBOARD
# ==========================================

HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport"
 content="width=device-width, initial-scale=1">

<title>QX QUANT PREMIUM</title>

<style>

*{
 box-sizing:border-box;
}

body{
 margin:0;
 padding:15px;
 background:#070b15;
 color:#f2f6ff;
 font-family:Arial,sans-serif;
}

.header{
 background:linear-gradient(135deg,#142a43,#101a2d);
 border:1px solid #294565;
 border-radius:18px;
 padding:22px;
 margin-bottom:15px;
}

.logo{
 font-size:32px;
 font-weight:900;
 color:#22dfcb;
}

.subtitle{
 color:#a9bad1;
 font-size:12px;
 letter-spacing:2px;
 margin-top:7px;
}

.card{
 background:#111c2e;
 border:1px solid #263c59;
 border-radius:16px;
 padding:17px;
 margin-bottom:15px;
}

.heading{
 font-size:13px;
 font-weight:bold;
 color:#9eb4d1;
 letter-spacing:1px;
 margin-bottom:12px;
}

.status{
 font-size:13px;
 line-height:1.9;
 color:#d6e2f5;
 overflow-wrap:anywhere;
}

select{
 width:100%;
 padding:15px;
 background:#182941;
 border:1px solid #345171;
 border-radius:12px;
 color:white;
 font-size:16px;
}

.star-button{
 width:100%;
 padding:20px;
 margin-top:15px;
 border:0;
 border-radius:15px;
 background:linear-gradient(110deg,#0b9b8e,#08736f);
 color:white;
 font-size:20px;
 font-weight:900;
 cursor:pointer;
}

.star-button:active{
 transform:scale(.98);
}

.signal{
 text-align:center;
 font-size:46px;
 font-weight:900;
 padding:25px 5px;
 color:#ffcc68;
}

.up{
 color:#39e5a0;
}

.down{
 color:#ff737d;
}

.wait{
 color:#ffcc68;
}

.reason{
 text-align:center;
 color:#aebed4;
 font-size:13px;
 line-height:1.7;
 overflow-wrap:anywhere;
}

.footer{
 text-align:center;
 font-size:11px;
 color:#758ba8;
 padding:15px;
}

</style>
</head>

<body>

<div class="header">
 <div class="logo">QX QUANT</div>
 <div class="subtitle">
 PREMIUM AI SIGNAL CENTER · M1
 </div>
</div>

<div class="card">

 <div class="heading">FEED CONNECTION</div>

 <div class="status" id="connection">
 Connecting...
 </div>

</div>

<div class="card">

 <div class="heading">SELECT MARKET</div>

 <select id="symbol">

  <option value="AUDCHF_otc">AUDCHF OTC</option>
  <option value="USDBDT_otc">USDBDT OTC</option>
  <option value="EURUSD_otc">EURUSD OTC</option>
  <option value="GBPUSD_otc">GBPUSD OTC</option>
  <option value="USDJPY_otc">USDJPY OTC</option>

  <option value="EURUSD">EURUSD FOREX</option>
  <option value="AUDCHF">AUDCHF FOREX</option>
  <option value="GBPUSD">GBPUSD FOREX</option>
  <option value="USDJPY">USDJPY FOREX</option>

 </select>

 <button
  class="star-button"
  id="starButton"
  onclick="starCommand()">

  ⭐ STAR SIGNAL

 </button>

 <div class="signal wait" id="signal">
  WAIT
 </div>

 <div class="reason" id="reason">
  Select market and press STAR SIGNAL
 </div>

</div>

<div class="card">

 <div class="heading">MARKET DATA</div>

 <div class="status" id="market">
  Waiting for data...
 </div>

</div>

<div class="card">

 <div class="heading">FEED DIAGNOSTICS</div>

 <div class="status" id="diagnostics">
  Loading...
 </div>

</div>

<div class="footer">
 QX QUANT · SIGNAL ONLY · NO AUTO TRADING
</div>


<script>

function safe(value){
 return String(value ?? "").replace(
  /[&<>"']/g,
  c => ({
   "&":"&amp;",
   "<":"&lt;",
   ">":"&gt;",
   '"':"&quot;",
   "'":"&#39;"
  }[c])
 );
}


function showSignal(data){

 const box = document.getElementById("signal");

 const signal = data.signal || "WAIT";

 box.innerText = signal;

 box.className =
  "signal " +
  (signal === "UP" ? "up" :
   signal === "DOWN" ? "down" : "wait");

 document.getElementById("reason").innerText =
  "Confidence: " + (data.confidence ?? 0) +
  "% | Candles: " + (data.candles ?? 0) +
  " | " + (data.reason || "");
}


async function starCommand(){

 const symbol =
  document.getElementById("symbol").value;

 const button =
  document.getElementById("starButton");

 const box =
  document.getElementById("signal");

 const reason =
  document.getElementById("reason");

 button.disabled = true;
 button.innerText = "ANALYZING...";

 box.innerText = "ANALYZING...";
 box.className = "signal wait";

 reason.innerText =
  "STAR COMMAND ACTIVATED · Checking market data";

 try{

  const response = await fetch("/api/star",{

   method:"POST",

   headers:{
    "Content-Type":"application/json"
   },

   body:JSON.stringify({
    symbol:symbol
   })

  });

  const data = await response.json();

  showSignal(data);

  if(!response.ok){
   reason.innerText =
    data.reason || data.error || "Command failed";
  }

 }catch(error){

  box.innerText = "WAIT";
  box.className = "signal wait";

  reason.innerText =
   "Server error: " + error;

 }finally{

  button.disabled = false;
  button.innerText = "⭐ STAR SIGNAL";

 }

}


async function refreshDashboard(){

 try{

  const response = await fetch("/api/state");

  const data = await response.json();

  const b = data.connection.biquote;
  const o = data.connection.otcfeed;

  document.getElementById("connection").innerHTML =

   "BiQuote Forex: " + safe(b.status) +

   "<br>Forex ticks: " + safe(b.tick_count) +

   "<br>Last Forex tick: " + safe(b.last_tick) +

   "<br>OTCFeed: " + safe(o.status) +

   "<br>OTC delayed: " + safe(o.delayed_minutes) +

   " minutes" +

   "<br>Total candles: " + safe(data.total_candles);


  const symbol =
   document.getElementById("symbol").value;

  const p = data.pairs[symbol];

  document.getElementById("market").innerHTML =

   "Market: " + safe(symbol) +

   "<br>Signal: " + safe(p.signal) +

   "<br>Candles: " + safe(p.candles) +

   "<br>Data age: " + safe(p.age_seconds) +

   " seconds" +

   "<br>Reason: " + safe(p.reason);


  document.getElementById("diagnostics").innerHTML =

   "BiQuote error: " + safe(b.error || "None") +

   "<br>OTCFeed error: " +
   safe(o.last_error || "None") +

   "<br>OTC retry: " +
   safe(o.retry_after || 0) + " seconds";

 }catch(error){

  document.getElementById("connection").innerText =
   "SERVER ERROR: " + error;

 }

}


refreshDashboard();

setInterval(refreshDashboard, 5000);

</script>

</body>
</html>
"""


@app.get("/")
def dashboard():

    start_feeds()

    return render_template_string(HTML)


# ==========================================
# SERVER START
# ==========================================

if __name__ == "__main__":

    start_feeds()

    port = int(os.getenv("PORT", "10000"))

    log.info("QX QUANT starting on port %s", port)

    app.run(
        host="0.0.0.0",
        port=port,
        debug=False,
        use_reloader=False,
        threaded=True
    )
