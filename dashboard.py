import os
import time
import logging
import threading
from datetime import datetime, timezone
from flask import Flask, jsonify, request

from candle_store import CandleStore
from market_qx_candles import MultiFeed
from scan import scan_all

# ---------------- CONFIG ----------------

APP_NAME = "QX QUANT"
PORT = int(os.getenv("PORT", "10000"))

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PERIOD = 60
SCAN_INTERVAL = max(15, int(os.getenv("SCAN_INTERVAL", "30")))
MIN_SCORE = float(os.getenv("MIN_SCORE", "80"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QXDashboard")

app = Flask(__name__)

store = CandleStore()
feed = MultiFeed(store)

lock = threading.RLock()
worker_started = False
stop_event = threading.Event()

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
    "worker_status": "STARTING",
}

# Prevent duplicate signal for same candle
last_signal_candle = {}


# ---------------- HELPERS ----------------

def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def safe_status():
    try:
        if hasattr(feed, "get_status"):
            result = feed.get_status()
            if isinstance(result, dict):
                return result
    except Exception:
        log.exception("Feed status read failed")

    return {}


def update_feed_state():
    status = safe_status()

    with lock:
        connection = status.get("connection") or status.get("status")

        if connection:
            state["connection"] = str(connection).upper()

        error = status.get("last_error") or status.get("error")
        if error:
            state["last_error"] = str(error)

        try:
            state["candles"] = int(store.count(period=PERIOD))
        except Exception:
            log.exception("Candle count failed")

        # OTCFeed REST data does not provide live ticks.
        state["ticks"] = 0


def normalize_result(result):
    if not isinstance(result, dict):
        return {
            "signal": "WAIT",
            "confidence": 0,
            "reason": "Invalid scanner response",
            "candles": 0
        }

    try:
        score = float(result.get("confidence", 0))
    except (TypeError, ValueError):
        score = 0

    signal = str(result.get("signal", "WAIT")).upper()

    if signal not in ("UP", "DOWN"):
        signal = "WAIT"

    if score < MIN_SCORE:
        signal = "WAIT"

    result["signal"] = signal
    result["confidence"] = round(score, 1)

    if signal == "WAIT":
        result["strength"] = "WAIT"

    return result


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
        new_signals = []

        for item in results:
            item = normalize_result(dict(item))
            asset = item.get("asset", "UNKNOWN")

            clean_results.append(item)

            if item["signal"] not in ("UP", "DOWN"):
                continue

            candle_time = item.get("candle_timestamp")

            if candle_time is None:
                continue

            with lock:
                previous_time = last_signal_candle.get(asset)

                if previous_time == candle_time:
                    continue

                last_signal_candle[asset] = candle_time

                signal_record = {
                    "asset": asset,
                    "signal": item["signal"],
                    "confidence": item["confidence"],
                    "strength": item.get("strength", "NORMAL"),
                    "reason": item.get("reason", ""),
                    "candle_timestamp": candle_time,
                    "time": now_text()
                }

                new_signals.append(signal_record)
                state["signals"].insert(0, signal_record)

                # Keep memory usage bounded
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

        update_feed_state()

        log.info(
            "Scan complete: total=%s UP=%s DOWN=%s WAIT=%s new=%s",
            len(clean_results),
            sum(x["signal"] == "UP" for x in clean_results),
            sum(x["signal"] == "DOWN" for x in clean_results),
            sum(x["signal"] == "WAIT" for x in clean_results),
            len(new_signals)
        )

        return True

    except Exception as exc:
        with lock:
            state["last_error"] = str(exc)

        log.exception("Scanner failed")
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

            status = safe_status()
            connection = str(
                status.get("connection") or
                status.get("status") or ""
            ).upper()

            # Do not repeatedly scan while provider is rate limited.
            if "RATE_LIMIT" in connection:
                with lock:
                    state["connection"] = "RATE_LIMITED"
                    state["worker_status"] = "WAITING_FOR_API_RESET"

                stop_event.wait(60)
                continue

            run_scan()

            with lock:
                state["worker_status"] = "RUNNING"

        except Exception as exc:
            with lock:
                state["last_error"] = str(exc)
                state["worker_status"] = "ERROR"

            log.exception("Background worker error")

        stop_event.wait(SCAN_INTERVAL)

    log.info("QX background worker stopped")


# ---------------- STARTUP ----------------

def start_workers():
    global worker_started

    with lock:
        if worker_started:
            return
        worker_started = True

    try:
        if hasattr(feed, "start"):
            feed.start()
        elif hasattr(feed, "connect"):
            feed.connect()

        log.info("Feed startup requested")

    except Exception as exc:
        with lock:
            state["last_error"] = str(exc)
            state["connection"] = "ERROR"

        log.exception("Feed startup failed")

    thread = threading.Thread(
        target=background_worker,
        name="QXBackgroundWorker",
        daemon=True
    )
    thread.start()


# ---------------- API ----------------

@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "app": APP_NAME,
        "time": now_text()
    })


@app.route("/api/state")
def api_state():
    update_feed_state()

    with lock:
        return jsonify({
            **state,
            "catalogue": SYMBOLS,
            "minimum_score": MIN_SCORE,
            "period": PERIOD,
            "signal_limit": "UNLIMITED",
            "auto_trading": False
        })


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


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", SYMBOLS[0])

    if symbol not in SYMBOLS:
        return jsonify({"error": "Unknown symbol"}), 400

    try:
        limit = min(500, max(1, int(request.args.get("limit", 100))))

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
        log.exception("Candle API failed")
        return jsonify({
            "symbol": symbol,
            "candles": [],
            "count": 0,
            "error": str(exc)
        }), 500


@app.route("/")
def index():
    return """
    <!doctype html>
    <html>
    <head>
      <meta name="viewport" content="width=device-width,initial-scale=1">
      <title>QX QUANT</title>
      <style>
        body{margin:0;background:#080d18;color:#eef3ff;
        font-family:Arial,sans-serif;padding:18px}
        .wrap{max-width:850px;margin:auto}
        h1{color:#65d9ff;text-align:center}
        .sub{text-align:center;color:#91a3bd}
        .panel,.market{background:#111b2c;border:1px solid #263750;
        border-radius:13px;padding:15px;margin:12px 0}
        .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
        .signal{font-size:27px;font-weight:bold;margin:10px 0}
        .up{color:#25e59b}.down{color:#ff637b}.wait{color:#f5c75e}
        button{width:100%;padding:15px;border:0;border-radius:10px;
        background:#087fc2;color:white;font-weight:bold;font-size:16px}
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
      <small>Signal only · No auto trading · Signals are not guaranteed profits.</small>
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
          let s=m.signal||'WAIT';
          let cls=s==='UP'?'up':s==='DOWN'?'down':'wait';
          html+='<div class="market"><b>'+name+'</b>'+
            '<div class="signal '+cls+'">'+s+'</div>'+
            'Confidence: '+(m.confidence||0)+'%<br>'+
            'Candles: '+(m.candles||0)+'<br>'+
            '<small>'+(m.reason||'Waiting for data')+'</small></div>';
        }
        document.getElementById('markets').innerHTML=html||'Waiting for candles...';
        let history='';
        for(const x of (d.signals||[]).slice(0,20)){
          history+='<p><b>'+x.asset+'</b> · '+x.signal+
            ' · '+x.confidence+'% · '+x.time+'</p>';
        }
        document.getElementById('history').innerHTML=history||'No confirmed signals yet';
      }catch(e){
        document.getElementById('status').textContent='Dashboard connection error';
      }
    }
    async function scanNow(){
      await fetch('/api/scan',{method:'POST'});
      refresh();
    }
    refresh();
    setInterval(refresh,5000);
    </script>
    </body></html>
    """


# ---------------- MAIN ----------------

if __name__ == "__main__":
    start_workers()
    app.run(host="0.0.0.0", port=PORT, threaded=True)