import os
import time
import logging
import threading
from datetime import datetime

from flask import Flask, jsonify, request
from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS, PERIOD
from scan import scan_all

# ---------------- CONFIG ----------------

PORT = int(os.getenv("PORT", "10000"))
SCAN_INTERVAL = max(15, int(os.getenv("SCAN_INTERVAL", "30")))
MIN_SCORE = float(os.getenv("MIN_SCORE", "80"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QXDashboard")

app = Flask(__name__)

# Correct MultiFeed initialization
store = CandleStore()

feed = MultiFeed(
    assets=SYMBOLS,
    periods=[PERIOD],
    store=store
)

lock = threading.RLock()
stop_event = threading.Event()

worker_started = False

state = {
    "connection": "STARTING",
    "last_error": None,
    "candles": 0,
    "ticks": 0,
    "signals_generated": 0,
    "last_scan": None,
    "busy": False,
    "markets": {},
    "signals": [],
    "signal_count": 0,
    "worker_status": "STARTING"
}

last_signal_candle = {}


# ---------------- HELPERS ----------------

def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def update_feed_state():
    try:
        status = feed.get_status()

        with lock:
            state["connection"] = status.get(
                "connection", state["connection"]
            )

            state["last_error"] = (
                status.get("last_error") or None
            )

            state["candles"] = store.count(period=PERIOD)

            # OTCFeed REST API has no live ticks.
            state["ticks"] = 0

    except Exception as exc:
        log.exception("Feed status update failed")

        with lock:
            state["last_error"] = str(exc)


def normalize_result(item):
    item = dict(item)

    try:
        confidence = float(item.get("confidence", 0))
    except (TypeError, ValueError):
        confidence = 0

    signal = str(item.get("signal", "WAIT")).upper()

    if signal not in ("UP", "DOWN"):
        signal = "WAIT"

    if confidence < MIN_SCORE:
        signal = "WAIT"

    item["signal"] = signal
    item["confidence"] = round(confidence, 1)

    if signal == "WAIT":
        item["strength"] = "WAIT"
    elif confidence >= 90:
        item["strength"] = "STRONG"
    else:
        item["strength"] = "NORMAL"

    return item


# ---------------- SCANNER ----------------

def run_scan():
    with lock:
        if state["busy"]:
            return False

        state["busy"] = True

    try:
        output = scan_all(
            assets=SYMBOLS,
            feed=feed,
            period=PERIOD,
            include_neutral=True
        )

        results = output.get("results", [])
        clean_results = []

        for raw in results:
            item = normalize_result(raw)
            asset = item.get("asset", "UNKNOWN")

            clean_results.append(item)

            if item["signal"] not in ("UP", "DOWN"):
                continue

            candle_time = item.get("candle_timestamp")

            if candle_time is None:
                continue

            with lock:
                if last_signal_candle.get(asset) == candle_time:
                    continue

                last_signal_candle[asset] = candle_time

                record = {
                    "asset": asset,
                    "signal": item["signal"],
                    "confidence": item["confidence"],
                    "strength": item["strength"],
                    "reason": item.get("reason", ""),
                    "candle_timestamp": candle_time,
                    "time": now_text()
                }

                state["signals"].insert(0, record)

                # Memory protection
                state["signals"] = state["signals"][:100]

                state["signals_generated"] += 1
                state["signal_count"] += 1

        with lock:
            state["markets"] = {
                item.get("asset", "UNKNOWN"): item
                for item in clean_results
            }

            state["last_scan"] = now_text()
            state["last_error"] = None

        log.info(
            "Scan complete: scanned=%s UP=%s DOWN=%s WAIT=%s",
            len(clean_results),
            sum(x["signal"] == "UP" for x in clean_results),
            sum(x["signal"] == "DOWN" for x in clean_results),
            sum(x["signal"] == "WAIT" for x in clean_results)
        )

        return True

    except Exception as exc:
        log.exception("Scanner failed")

        with lock:
            state["last_error"] = str(exc)

        return False

    finally:
        with lock:
            state["busy"] = False


# ---------------- BACKGROUND WORKER ----------------

def background_worker():
    log.info("QX background worker started")

    while not stop_event.is_set():

        try:
            update_feed_state()

            # Scan stored candles even if API is rate limited.
            # No new API requests are made by this scanner.
            run_scan()

            with lock:
                state["worker_status"] = "RUNNING"

        except Exception as exc:
            log.exception("Background worker error")

            with lock:
                state["worker_status"] = "ERROR"
                state["last_error"] = str(exc)

        stop_event.wait(SCAN_INTERVAL)

    log.info("QX background worker stopped")


# ---------------- START WORKERS ----------------

def start_workers():
    global worker_started

    with lock:
        if worker_started:
            return

        worker_started = True

    try:
        feed.start()
        log.info("OTCFeed start requested")

    except Exception as exc:
        log.exception("OTCFeed startup failed")

        with lock:
            state["connection"] = "ERROR"
            state["last_error"] = str(exc)

    thread = threading.Thread(
        target=background_worker,
        daemon=True,
        name="QXDashboardWorker"
    )

    thread.start()


# ---------------- HEALTH ----------------

@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "app": "QX QUANT",
        "time": now_text()
    })


# ---------------- STATE API ----------------

@app.route("/api/state")
def api_state():
    update_feed_state()

    with lock:
        result = dict(state)
        result["catalogue"] = SYMBOLS
        result["minimum_score"] = MIN_SCORE
        result["period"] = PERIOD
        result["signal_limit"] = "UNLIMITED"
        result["auto_trading"] = False

        return jsonify(result)


# ---------------- MANUAL SCAN ----------------

@app.route("/api/scan", methods=["GET", "POST"])
def api_scan():
    success = run_scan()

    with lock:
        return jsonify({
            "ok": success,
            "busy": state["busy"],
            "markets": state["markets"],
            "last_scan": state["last_scan"],
            "error": state["last_error"]
        })


# ---------------- CANDLE API ----------------

@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", SYMBOLS[0])

    if symbol not in SYMBOLS:
        return jsonify({"error": "Unknown symbol"}), 400

    try:
        limit = min(
            500,
            max(1, int(request.args.get("limit", 100)))
        )

        rows = feed.get_candles(
            symbol,
            period=PERIOD,
            limit=limit,
            completed_only=True
        )

        return jsonify({
            "symbol": symbol,
            "candles": rows or [],
            "count": len(rows or [])
        })

    except Exception as exc:
        log.exception("Candle API error")

        return jsonify({
            "symbol": symbol,
            "candles": [],
            "count": 0,
            "error": str(exc)
        }), 500


# ---------------- DASHBOARD ----------------

@app.route("/")
def index():
    return """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT</title>

<style>
*{box-sizing:border-box}
body{
 margin:0;
 padding:16px;
 background:#080d18;
 color:#eef3ff;
 font-family:Arial,sans-serif
}
.wrap{max-width:850px;margin:auto}
h1{text-align:center;color:#65d9ff}
.sub{text-align:center;color:#91a3bd;margin-bottom:18px}
.panel,.market{
 background:#111b2c;
 border:1px solid #263750;
 border-radius:13px;
 padding:15px;
 margin:12px 0
}
.grid{
 display:grid;
 grid-template-columns:repeat(auto-fit,minmax(220px,1fr));
 gap:10px
}
.signal{font-size:27px;font-weight:bold;margin:10px 0}
.up{color:#25e59b}
.down{color:#ff637b}
.wait{color:#f5c75e}
button{
 width:100%;
 padding:15px;
 border:0;
 border-radius:10px;
 background:#087fc2;
 color:white;
 font-weight:bold;
 font-size:16px
}
small{color:#9aabc3}
</style>
</head>

<body>
<div class="wrap">

<h1>QX QUANT</h1>
<div class="sub">PREMIUM AI SIGNAL CENTER · M1 OTC</div>

<div class="panel" id="status">Connecting...</div>

<button onclick="scanNow()">START / GENERATE SIGNAL</button>

<h3>MARKET SIGNALS</h3>
<div class="grid" id="markets"></div>

<h3>RECENT SIGNALS</h3>
<div class="panel" id="history">No signals yet</div>

<small>SIGNAL ONLY · NO AUTO TRADING</small>

</div>

<script>
async function refresh(){
 try{
  const r=await fetch('/api/state');
  const d=await r.json();

  document.getElementById('status').innerHTML=
   'Connection: '+d.connection+
   '<br>Total Candles: '+d.candles+
   '<br>Live Ticks: '+d.ticks+
   '<br>Signals Generated: '+d.signals_generated+
   '<br>Last Scan: '+(d.last_scan||'Waiting')+
   (d.last_error?'<br>Error: '+d.last_error:'');

  let html='';

  for(const [name,m] of Object.entries(d.markets||{})){
   const s=m.signal||'WAIT';
   const cls=s==='UP'?'up':s==='DOWN'?'down':'wait';

   html+=
    '<div class="market">'+
    '<b>'+name+'</b>'+
    '<div class="signal '+cls+'">'+s+'</div>'+
    'Confidence: '+(m.confidence||0)+'%<br>'+
    'Candles: '+(m.candles||0)+'<br>'+
    '<small>'+(m.reason||'Waiting for data')+'</small>'+
    '</div>';
  }

  document.getElementById('markets').innerHTML=
   html||'Waiting for candles...';

  let history='';

  for(const x of (d.signals||[]).slice(0,20)){
   history+='<p><b>'+x.asset+'</b> · '+
    x.signal+' · '+x.confidence+'% · '+x.time+'</p>';
  }

  document.getElementById('history').innerHTML=
   history||'No confirmed signals yet';

 }catch(e){
  document.getElementById('status').textContent=
   'Dashboard connection error';
 }
}

async function scanNow(){
 await fetch('/api/scan',{method:'POST'});
 refresh();
}

refresh();
setInterval(refresh,5000);
</script>
</body>
</html>
"""


# ---------------- MAIN ----------------

if __name__ == "__main__":
    start_workers()

    app.run(
        host="0.0.0.0",
        port=PORT,
        threaded=True
    )