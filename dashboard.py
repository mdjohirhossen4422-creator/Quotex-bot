import os
import time
import logging
import threading

from flask import (
    Flask,
    jsonify,
    render_template_string,
    request
)

from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS
from scan import analyze_pair


# ==============================
# LOGGING
# ==============================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QX")

app = Flask(__name__)


# ==============================
# CORS SUPPORT
# ==============================

@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Methods"] = (
        "GET, POST, OPTIONS"
    )
    response.headers["Access-Control-Allow-Headers"] = (
        "Content-Type, Authorization"
    )
    response.headers["Access-Control-Max-Age"] = "86400"
    return response


# ==============================
# DATABASE AND FEED
# ==============================

store = CandleStore()

feed = MultiFeed(
    assets=SYMBOLS,
    periods=[60],
    store=store
)

lock = threading.RLock()

last_signal_candle = {}
signal_history = []


# ==============================
# ORIGINAL DASHBOARD HTML
# ==============================

HTML = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT - M1 OTC</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#080d18;color:#eaf1ff;font-family:Arial}
main{max-width:900px;margin:auto;padding:18px}
h1{text-align:center;color:#51d6ff}
.sub{text-align:center;color:#8fa4c3;margin-bottom:22px}
.status,.card{background:#111c30;border:1px solid #293b58;
border-radius:14px;padding:16px;margin-bottom:14px}
.card h3{color:#7cc9ff;margin:0 0 10px}
.signal{font-size:30px;font-weight:bold;margin:10px 0}
.UP{color:#36e6a0}.DOWN{color:#ff7185}.WAIT{color:#ffc45b}
button{width:100%;padding:16px;border:0;border-radius:12px;
background:#168bd0;color:white;font-weight:bold;font-size:17px}
small{color:#a2b4cf}
</style>
</head>
<body>
<main>
<h1>QX QUANT</h1>
<div class="sub">PREMIUM AI SIGNAL CENTER · M1 OTC</div>
<div class="status" id="status">Loading...</div>
<button onclick="generate()">START / GENERATE SIGNAL</button>
<div id="cards"></div>
</main>

<script>
async function refresh(){
 try{
  const r=await fetch('/api/state');
  if(!r.ok) throw new Error('HTTP '+r.status);

  const d=await r.json();

  document.getElementById('status').innerHTML=
   'Connection: '+d.connection+'<br>'+
   'Total Candles: '+d.total_candles+'<br>'+
   'Live Ticks: '+d.live_ticks+'<br>'+
   'Signals Generated: '+d.signals_generated+
   (d.error?'<br>Error: '+d.error:'');

  let html='';

  for(const [symbol,s] of Object.entries(d.signals || {})){
   html+=`<div class="card">
   <h3>${symbol}</h3>
   <div class="signal ${s.signal}">${s.signal}</div>
   Confidence: ${s.confidence}%<br>
   Candles: ${s.candles}<br>
   <small>${s.reason||''}</small>
   </div>`;
  }

  document.getElementById('cards').innerHTML=html;

 }catch(e){
  document.getElementById('status').innerText=
   'Dashboard API Error: '+e.message;
 }
}

async function generate(){
 try{
  const r=await fetch('/api/generate',{
   method:'POST'
  });

  if(!r.ok) throw new Error('HTTP '+r.status);

  await refresh();

 }catch(e){
  alert('Signal request failed: '+e.message);
 }
}

refresh();
setInterval(refresh,15000);
</script>

</body>
</html>
"""


# ==============================
# SIGNAL ENGINE
# ==============================

def build_signals():

    results = {}

    with lock:

        for symbol in SYMBOLS:

            try:

                candles = store.get_candles(
                    symbol,
                    limit=200,
                    completed_only=True
                )

                analysis = analyze_pair(candles)

                candle_time = analysis.get(
                    "candle_timestamp"
                )

                if analysis["signal"] in ("UP", "DOWN"):

                    if candle_time is None:

                        analysis = {
                            "signal": "WAIT",
                            "confidence": 0,
                            "reason": "Candle timestamp missing"
                        }

                    elif last_signal_candle.get(symbol) == candle_time:

                        analysis = {
                            "signal": "WAIT",
                            "confidence": analysis["confidence"],
                            "reason": "Already generated for this candle"
                        }

                    else:

                        last_signal_candle[symbol] = candle_time

                        signal_history.append({
                            "symbol": symbol,
                            "signal": analysis["signal"],
                            "confidence": analysis["confidence"],
                            "timestamp": int(time.time()),
                            "candle_timestamp": candle_time
                        })

                analysis["candles"] = len(candles)

                results[symbol] = analysis

            except Exception as exc:

                log.exception(
                    "Candle read failed: %s",
                    symbol
                )

                results[symbol] = {
                    "signal": "WAIT",
                    "confidence": 0,
                    "candles": 0,
                    "reason": "Candle read failed: " + str(exc)
                }

    return results


# ==============================
# HOME
# ==============================

@app.route("/")
def home():

    return render_template_string(HTML)


# ==============================
# API STATE
# ==============================

@app.route("/api/state", methods=["GET"])
def api_state():

    try:

        signals = build_signals()

        feed_state = feed.state()

        return jsonify({

            "connection": feed_state["status"],

            "error": feed_state["last_error"],

            "total_candles": store.count(),

            "live_ticks": 0,

            "signals_generated": len(signal_history),

            "signals": signals,

            "last_update": feed_state["last_update"]

        })

    except Exception as exc:

        log.exception("Dashboard state failed")

        return jsonify({
            "error": str(exc)
        }), 500


# ==============================
# GENERATE SIGNAL
# ==============================

@app.route(
    "/api/generate",
    methods=["POST"]
)
def api_generate():

    return jsonify({
        "ok": True,
        "signals": build_signals()
    })


# ==============================
# CANDLE DATA
# ==============================

@app.route("/api/candles", methods=["GET"])
def api_candles():

    symbol = request.args.get(
        "symbol",
        SYMBOLS[0]
    )

    if symbol not in SYMBOLS:

        return jsonify({
            "error": "Unknown symbol"
        }), 400

    try:

        limit = min(
            500,
            max(
                1,
                int(request.args.get("limit", 100))
            )
        )

    except ValueError:

        return jsonify({
            "error": "Invalid limit"
        }), 400

    try:

        data = store.get_candles(
            symbol,
            limit=limit,
            completed_only=False
        )

        return jsonify({

            "symbol": symbol,

            "candles": data

        })

    except Exception as exc:

        log.exception(
            "Candle read failed: %s",
            symbol
        )

        return jsonify({
            "error": str(exc)
        }), 500


# ==============================
# HEALTH CHECK
# ==============================

@app.route("/health", methods=["GET"])
def health():

    return jsonify({

        "ok": True,

        "connection": feed.status,

        "time": int(time.time())

    })


# ==============================
# START FEED
# ==============================

feed.start()


# ==============================
# START SERVER
# ==============================

if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=int(os.getenv("PORT", "10000")),
        threaded=True
    )
