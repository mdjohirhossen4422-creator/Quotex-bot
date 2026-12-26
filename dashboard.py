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

all_pairs = OTC_PAIRS + FOREX_PAIRS

# Start both feeds once per application process.
biquote = BiQuoteFeed(store)
otcfeed = MultiFeed(
    assets=OTC_PAIRS,
    periods=[60],
    store=store
)

start_lock = threading.Lock()
feeds_started = False


def start_feeds():
    global feeds_started

    with start_lock:
        if feeds_started:
            return

        feeds_started = True

    log.info("Starting QX QUANT data feeds")

    try:
        biquote.start()
        log.info("BiQuote Forex feed start requested")
    except Exception:
        log.exception("BiQuote startup failed")

    try:
        otcfeed.start()
        log.info("OTCFeed worker start requested")
    except Exception:
        log.exception("OTCFeed startup failed")


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def age_seconds(symbol):
    timestamp = store.latest_timestamp(symbol)

    if timestamp is None:
        return None

    return max(0, int(time.time()) - int(timestamp))


def pair_status(symbol):
    candles = store.get_candles(
        symbol,
        limit=100,
        completed_only=True
    )

    age = age_seconds(symbol)

    if symbol in OTC_PAIRS:
        feed = otcfeed.state()
        status = feed.get("status", "NOT_STARTED")

        # OTCFeed is delayed by 15 minutes, not a live OTC stream.
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": (
                "OTCFeed daily limit reached"
                if status == "RATE_LIMITED"
                else "OTC data is delayed 15 minutes; live M1 signal unavailable"
            )
        }

    if symbol not in FOREX_PAIRS:
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "Unknown market"
        }

    state = biquote.state()

    if state["status"] != "CONNECTED":
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "BiQuote Forex feed is not connected"
        }

    if len(candles) < 13:
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "Need at least 13 completed M1 candles"
        }

    if age is None or age > 180:
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "Forex candle data is stale"
        }

    result = analyze_pair(candles)

    signal = result.get("signal", "WAIT")
    if signal not in ("UP", "DOWN"):
        signal = "WAIT"

    return {
        "symbol": symbol,
        "signal": signal,
        "confidence": result.get("confidence") or 0,
        "candles": len(candles),
        "age_seconds": age,
        "reason": result.get("reason", "")
    }


@app.get("/")
def home():
    return render_template_string(HTML)


@app.get("/health")
def health():
    return jsonify({
        "status": "ok",
        "time": utc_now()
    })


@app.get("/api/state")
def api_state():
    pairs = {
        symbol: pair_status(symbol)
        for symbol in all_pairs
    }

    return jsonify({
        "app": "QX QUANT",
        "connection": {
            "biquote": biquote.state(),
            "otcfeed": otcfeed.state()
        },
        "total_candles": store.count(),
        "pairs": pairs,
        "server_time": utc_now()
    })


@app.get("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "").strip()

    if symbol not in all_pairs:
        return jsonify({"error": "Invalid symbol"}), 400

    try:
        limit = max(
            1,
            min(int(request.args.get("limit", 100)), 500)
        )
    except ValueError:
        return jsonify({"error": "Invalid limit"}), 400

    candles = store.get_candles(
        symbol,
        limit=limit,
        completed_only=True
    )

    return jsonify({
        "symbol": symbol,
        "candles": candles,
        "count": len(candles),
        "age_seconds": age_seconds(symbol)
    })


@app.post("/api/signal")
def api_signal():
    body = request.get_json(silent=True) or {}
    symbol = str(body.get("symbol", "")).strip()

    if symbol not in all_pairs:
        return jsonify({"error": "Invalid symbol"}), 400

    result = pair_status(symbol)
    result["generated_at"] = utc_now()

    return jsonify(result)


HTML = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;padding:16px;background:#080d18;color:#edf3ff;
 font-family:Arial,sans-serif
}
header,.panel{
 background:#111d30;border:1px solid #263c5b;
 border-radius:16px;padding:17px;margin-bottom:14px
}
h1{margin:0;color:#20d8c5;font-size:34px}
.sub,.small{color:#9aabc4;font-size:13px;margin-top:7px}
.status{font-size:14px;color:#b6c7dd;line-height:1.65}
select,button{
 width:100%;padding:15px;border-radius:11px;
 border:1px solid #344b6b;background:#182840;
 color:white;font-size:16px;margin-top:12px
}
button{background:#07877e;font-weight:bold}
.signal{
 font-size:40px;font-weight:bold;text-align:center;
 padding:22px;color:#ffcb68
}
.up{color:#36e6a0}.down{color:#ff737d}.wait{color:#ffcb68}
.market{font-weight:bold;margin-bottom:8px}
</style>
</head>
<body>
<header>
<h1>QX QUANT</h1>
<div class="sub">PREMIUM AI SIGNAL CENTER · M1</div>
</header>

<div class="panel">
<div class="market">CONNECTION STATUS</div>
<div class="status" id="connection">Starting feeds...</div>
</div>

<div class="panel">
<div class="market">SELECT MARKET</div>
<select id="symbol" onchange="refresh()">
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

<button onclick="generate()">⭐ GENERATE SIGNAL</button>
<div class="signal wait" id="signal">WAIT</div>
<div class="small" id="details">Waiting for fresh market data</div>
</div>

<div class="panel">
<div class="market">LIVE MARKET DATA</div>
<div class="status" id="marketdata">Loading...</div>
</div>

<div class="panel">
<div class="market">FEED DETAILS</div>
<div class="status" id="feederrors">Loading...</div>
</div>

<script>
let latestState = null;

function esc(v){
 return String(v ?? "").replace(/[&<>"']/g, c => ({
  "&":"&amp;","<":"&lt;",">":"&gt;",
  '"':"&quot;","'":"&#39;"
 }[c]));
}

async function refresh(){
 try{
  const response = await fetch("/api/state");
  const data = await response.json();
  latestState = data;

  const b = data.connection.biquote;
  const o = data.connection.otcfeed;

  document.getElementById("connection").innerHTML =
   "BiQuote Forex: "+esc(b.status)+
   "<br>Forex ticks: "+esc(b.tick_count)+
   "<br>Last Forex tick: "+esc(b.last_tick ?? "None")+
   "<br>OTCFeed: "+esc(o.status)+
   "<br>OTC delay: "+esc(o.delayed_minutes)+" minutes"+
   "<br>Total candles: "+esc(data.total_candles);

  const symbol = document.getElementById("symbol").value;
  const p = data.pairs[symbol];

  document.getElementById("marketdata").innerHTML =
   esc(symbol)+
   "<br>Signal: "+esc(p.signal)+
   "<br>Completed candles: "+esc(p.candles)+
   "<br>Data age: "+esc(p.age_seconds ?? "None")+" seconds"+
   "<br>Reason: "+esc(p.reason);

  document.getElementById("feederrors").innerHTML =
   "BiQuote: "+esc(b.error || "No error")+
   "<br>OTCFeed: "+esc(o.last_error || "No error")+
   "<br>OTC retry after: "+esc(o.retry_after || 0)+" seconds";

 }catch(error){
  document.getElementById("connection").innerText =
   "SERVER ERROR: "+error;
 }
}

async function generate(){
 const symbol = document.getElementById("symbol").value;
 const box = document.getElementById("signal");
 const details = document.getElementById("details");

 box.innerText = "ANALYZING...";
 box.className = "signal wait";
 details.innerText = "Checking fresh completed candles...";

 try{
  const response = await fetch("/api/signal",{
   method:"POST",
   headers:{"Content-Type":"application/json"},
   body:JSON.stringify({symbol})
  });

  const data = await response.json();

  box.innerText = data.signal || "WAIT";
  box.className = "signal "+
   (data.signal==="UP" ? "up" :
    data.signal==="DOWN" ? "down" : "wait");

  details.innerText =
   "Confidence: "+(data.confidence ?? 0)+"%"+
   " | Candles: "+data.candles+
   " | "+(data.reason || "");

  refresh();

 }catch(error){
  box.innerText = "WAIT";
  box.className = "signal wait";
  details.innerText = "Server error: "+error;
 }
}

refresh();
setInterval(refresh,5000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    start_feeds()
    port = int(os.environ.get("PORT", "10000"))
    app.run(
        host="0.0.0.0",
        port=port,
        debug=False,
        use_reloader=False
    )
