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
# SETTINGS
# ==============================

MIN_CANDLES = 8
MAX_CANDLE_AGE_SECONDS = 1800


# ==============================
# CORS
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

MAX_HISTORY = 500


# ==============================
# ORIGINAL DASHBOARD DESIGN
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

let busy = false;

async function refresh(){

 try{

  const r = await fetch('/api/state');

  if(!r.ok) throw new Error('HTTP '+r.status);

  const d = await r.json();

  document.getElementById('status').innerHTML =
   'Connection: '+d.connection+'<br>'+
   'Total Candles: '+d.total_candles+'<br>'+
   'Live Ticks: '+d.live_ticks+'<br>'+
   'Live Stream: '+(d.live_stream_available?'AVAILABLE':'NOT AVAILABLE')+'<br>'+
   'OTCharts: '+d.otcharts_status+'<br>'+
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

  document.getElementById('status').innerText =
   'Dashboard API Error: '+e.message;

 }

}


async function generate(){

 if(busy) return;

 busy = true;

 try{

  const r = await fetch('/api/generate',{
   method:'POST'
  });

  if(!r.ok) throw new Error('HTTP '+r.status);

  await refresh();

 }catch(e){

  alert('Signal request failed: '+e.message);

 }finally{

  busy = false;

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

                if len(candles) < MIN_CANDLES:

                    results[symbol] = {
                        "signal": "WAIT",
                        "confidence": 0,
                        "candles": len(candles),
                        "reason": (
                            f"Need {MIN_CANDLES} completed candles; "
                            f"got {len(candles)}"
                        )
                    }

                    continue

                # ==============================
                # DATA FRESHNESS CHECK
                # ==============================

                latest_timestamp = int(
                    candles[-1]["timestamp"]
                )

                candle_age = int(time.time()) - latest_timestamp

                if candle_age > MAX_CANDLE_AGE_SECONDS:

                    results[symbol] = {
                        "signal": "WAIT",
                        "confidence": 0,
                        "candles": len(candles),
                        "reason": (
                            f"Data is stale ({candle_age // 60} minutes old)"
                        )
                    }

                    continue

                if candle_age < 0:

                    results[symbol] = {
                        "signal": "WAIT",
                        "confidence": 0,
                        "candles": len(candles),
                        "reason": "Candle timestamp is in the future"
                    }

                    continue

                # ==============================
                # ANALYSIS
                # ==============================

                analysis = analyze_pair(candles)

                if not isinstance(analysis, dict):

                    raise ValueError(
                        "Invalid analysis response"
                    )

                candle_time = analysis.get(
                    "candle_timestamp"
                )

                signal = analysis.get(
                    "signal", "WAIT"
                )

                confidence = analysis.get(
                    "confidence", 0
                )

                if signal not in (
                    "UP", "DOWN", "WAIT"
                ):

                    signal = "WAIT"

                if signal in ("UP", "DOWN"):

                    if candle_time is None:

                        analysis = {
                            "signal": "WAIT",
                            "confidence": 0,
                            "reason": (
                                "Candle timestamp missing"
                            )
                        }

                    elif (
                        last_signal_candle.get(symbol)
                        == candle_time
                    ):

                        analysis = {
                            "signal": "WAIT",
                            "confidence": confidence,
                            "reason": (
                                "Already generated for this candle"
                            )
                        }

                    else:

                        last_signal_candle[symbol] = (
                            candle_time
                        )

                        signal_history.append({

                            "symbol": symbol,

                            "signal": signal,

                            "confidence": confidence,

                            "timestamp": int(time.time()),

                            "candle_timestamp": candle_time

                        })

                        if len(signal_history) > MAX_HISTORY:

                            del signal_history[
                                :-MAX_HISTORY
                            ]

                analysis["candles"] = len(candles)

                results[symbol] = analysis

            except Exception as exc:

                log.exception(
                    "Analysis failed: %s",
                    symbol
                )

                results[symbol] = {

                    "signal": "WAIT",

                    "confidence": 0,

                    "candles": 0,

                    "reason": (
                        "Analysis error: " + str(exc)
                    )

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

        feed_state = feed.get_status()

        return jsonify({

            "connection": feed_state.get(
                "status", "UNKNOWN"
            ),

            "error": feed_state.get(
                "last_error", ""
            ),

            "total_candles": store.count(),

            "live_ticks": feed_state.get(
                "live_ticks", 0
            ),

            "live_stream_available": (
                feed_state.get(
                    "live_stream_available", False
                )
            ),

            "otcharts_status": (
                feed_state.get(
                    "otcharts_status", "UNKNOWN"
                )
            ),

            "otcharts_key_configured": (
                feed_state.get(
                    "otcharts_key_configured", False
                )
            ),

            "otcharts_symbols": (
                feed_state.get(
                    "otcharts_symbols", []
                )
            ),

            "data_mode": feed_state.get(
                "data_mode", "UNKNOWN"
            ),

            "signals_generated": len(
                signal_history
            ),

            "signals": signals,

            "last_update": feed_state.get(
                "last_update"
            ),

            "last_request": feed_state.get(
                "last_request"
            ),

            "last_saved": feed_state.get(
                "last_saved", 0
            ),

            "retry_after": feed_state.get(
                "retry_after", 0
            )

        })

    except Exception as exc:

        log.exception(
            "Dashboard state failed"
        )

        return jsonify({

            "error": str(exc),

            "connection": "ERROR",

            "live_ticks": 0,

            "live_stream_available": False

        }), 500


# ==============================
# GENERATE SIGNAL
# ==============================

@app.route(
    "/api/generate",
    methods=["POST"]
)
def api_generate():

    try:

        signals = build_signals()

        return jsonify({

            "ok": True,

            "signals": signals,

            "signals_generated": len(
                signal_history
            )

        })

    except Exception as exc:

        log.exception(
            "Signal generation failed"
        )

        return jsonify({

            "ok": False,

            "error": str(exc)

        }), 500


# ==============================
# SIGNAL HISTORY
# ==============================

@app.route("/api/history", methods=["GET"])
def api_history():

    with lock:

        return jsonify({

            "count": len(signal_history),

            "history": list(
                reversed(signal_history)
            )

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
                int(
                    request.args.get(
                        "limit", 100
                    )
                )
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

            "count": len(data),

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
# FEED STATUS
# ==============================

@app.route("/api/feed", methods=["GET"])
def api_feed():

    return jsonify(feed.get_status())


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

        port=int(
            os.getenv("PORT", "10000")
        ),

        threaded=True

    )
