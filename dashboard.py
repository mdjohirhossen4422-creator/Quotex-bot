import os
import time
import threading
from datetime import datetime, timezone

from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore
from scan import analyze_pair

app = Flask(__name__)

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
store = CandleStore(DB_PATH)

OTC_PAIRS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

FOREX_PAIRS = [
    "EURUSD",
    "AUDCHF",
    "GBPUSD",
    "USDJPY",
]

lock = threading.RLock()

feed_state = {
    "biquote": {
        "status": "NOT_STARTED",
        "last_tick": None,
        "error": ""
    },
    "otcfeed": {
        "status": "NOT_STARTED",
        "last_update": None,
        "error": "",
        "delayed_minutes": 15,
        "live_ticks": 0
    }
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def data_age(symbol):
    ts = store.latest_timestamp(symbol)

    if not ts:
        return None

    return max(0, int(time.time()) - int(ts))


def pair_status(symbol):
    candles = store.get_candles(
        symbol,
        limit=100,
        completed_only=True
    )

    age = data_age(symbol)

    if len(candles) < 13:
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "Need at least 13 completed candles"
        }

    if age is None or age > 180:
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "Data is stale"
        }

    result = analyze_pair(candles)

    if not isinstance(result, dict):
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "age_seconds": age,
            "reason": "Invalid analysis result"
        }

    signal = result.get("signal", "WAIT")

    if signal not in ("UP", "DOWN"):
        signal = "WAIT"

    return {
        "symbol": symbol,
        "signal": signal,
        "confidence": result.get("confidence", 0),
        "candles": len(candles),
        "age_seconds": age,
        "reason": result.get("reason", "")
    }


@app.get("/")
def home():
    return render_template_string(HTML)


@app.get("/api/state")
def api_state():
    with lock:
        biquote = dict(feed_state["biquote"])
        otcfeed = dict(feed_state["otcfeed"])

    pairs = {}

    for symbol in OTC_PAIRS + FOREX_PAIRS:
        pairs[symbol] = pair_status(symbol)

    return jsonify({
        "app": "QX QUANT",
        "connection": {
            "biquote": biquote,
            "otcfeed": otcfeed
        },
        "total_candles": store.count(),
        "pairs": pairs,
        "server_time": utc_now()
    })


@app.get("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "").strip()
    limit = request.args.get("limit", "100")

    if symbol not in OTC_PAIRS + FOREX_PAIRS:
        return jsonify({"error": "Invalid symbol"}), 400

    try:
        limit = max(1, min(int(limit), 500))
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
        "age_seconds": data_age(symbol)
    })


@app.post("/api/signal")
def api_signal():
    body = request.get_json(silent=True) or {}
    symbol = str(body.get("symbol", "")).strip()

    if symbol not in OTC_PAIRS + FOREX_PAIRS:
        return jsonify({"error": "Invalid symbol"}), 400

    result = pair_status(symbol)

    result["generated_at"] = utc_now()

    return jsonify(result)


@app.get("/health")
def health():
    return jsonify({
        "status": "ok",
        "time": utc_now()
    })


HTML = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;background:#080d18;color:#edf3ff;
 font-family:Arial,sans-serif;padding:16px
}
header{
 background:#111d30;border:1px solid #263c5b;
 border-radius:16px;padding:18px;margin-bottom:16px
}
h1{margin:0;color:#48d9c4}
.sub{color:#9aabc4;font-size:12px;margin-top:6px}
.panel{
 background:#111a2b;border:1px solid #263751;
 border-radius:14px;padding:14px;margin-bottom:12px
}
.status{font-size:13px;color:#aabbd3}
select,button{
 width:100%;padding:14px;border-radius:10px;
 border:1px solid #344b6b;background:#182840;
 color:white;font-size:15px;margin-top:10px
}
button{background:#087e76;font-weight:bold}
.signal{
 font-size:36px;font-weight:bold;text-align:center;
 padding:20px;color:#f4f7ff
}
.wait{color:#ffcb68}
.up{color:#36e6a0}
.down{color:#ff737d}
.small{font-size:12px;color:#9aabc4}
</style>
</head>
<body>

<header>
<h1>QX QUANT</h1>
<div class="sub">PREMIUM AI SIGNAL CENTER · M1</div>
</header>

<div class="panel">
<b>CONNECTION STATUS</b>
<div class="status" id="connection">Loading...</div>
</div>

<div class="panel">
<b>SELECT MARKET</b>
<select id="symbol">
<option>AUDCHF_otc</option>
<option>USDBDT_otc</option>
<option>EURUSD_otc</option>
<option>GBPUSD_otc</option>
<option>USDJPY_otc</option>
<option>AUDCHF</option>
<option>EURUSD</option>
<option>GBPUSD</option>
<option>USDJPY</option>
</select>

<button onclick="generate()">⭐ GENERATE SIGNAL</button>

<div class="signal wait" id="signal">WAIT</div>
<div class="small" id="details">Press Generate Signal</div>
</div>

<div class="panel">
<b>LIVE CANDLE DATA</b>
<div class="status" id="candles">Loading...</div>
</div>

<script>
async function refresh(){
 try{
  const r=await fetch('/api/state');
  const d=await r.json();

  const b=d.connection.biquote;
  const o=d.connection.otcfeed;

  document.getElementById('connection').innerHTML=
   'BiQuote Forex: '+b.status+
   '<br>OTCFeed: '+o.status+
   '<br>OTC delayed: '+o.delayed_minutes+' minutes'+
   '<br>Total candles: '+d.total_candles;

  const s=document.getElementById('symbol').value;
  const p=d.pairs[s];

  document.getElementById('candles').innerHTML=
   s+'<br>Candles: '+p.candles+
   '<br>Data age: '+p.age_seconds+' seconds';
 }catch(e){
  document.getElementById('connection').innerText=
   'SERVER ERROR: '+e;
 }
}

async function generate(){
 const symbol=document.getElementById('symbol').value;
 const box=document.getElementById('signal');
 const details=document.getElementById('details');

 box.innerText='ANALYZING...';
 box.className='signal wait';
 details.innerText='Checking fresh completed candles...';

 try{
  const r=await fetch('/api/signal',{
   method:'POST',
   headers:{'Content-Type':'application/json'},
   body:JSON.stringify({symbol})
  });

  const d=await r.json();

  box.innerText=d.signal || 'WAIT';
  box.className='signal '+
   (d.signal==='UP'?'up':d.signal==='DOWN'?'down':'wait');

  details.innerText=
   'Confidence: '+(d.confidence || 0)+'%'+
   ' | Candles: '+d.candles+
   ' | '+(d.reason || '');
 }catch(e){
  box.innerText='WAIT';
  details.innerText='Server error: '+e;
 }
}

refresh();
setInterval(refresh,5000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
