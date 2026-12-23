import os
import time
import logging
import threading
from collections import deque
from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS
from scan import scan_all

# --------------------------------------------------
# CONFIG
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QXDashboard")

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

MIN_SIGNAL_SCORE = 80

app = Flask(__name__)

store = CandleStore()

feed = MultiFeed(
    assets=SYMBOLS,
    periods=[PERIOD],
    store=store
)

lock = threading.RLock()

history = deque(maxlen=200)
last_signal_candle = {}

state = {
    "service": "QX QUANT PREMIUM",
    "connection": "STARTING",
    "busy": False,
    "candles": 0,
    "ticks": 0,
    "catalogue": SYMBOLS,
    "markets": {},
    "last_error": "",
    "last_scan": 0,
    "scanned": 0,
    "ready": 0,
    "waiting": len(SYMBOLS),
    "engine": "M1 HYBRID SCANNER",
    "timeframe": "M1",
    "history": []
}


# --------------------------------------------------
# FEED
# --------------------------------------------------

def start_feed():
    try:
        feed.start()
        log.info("OTCFeed start requested")
    except Exception as exc:
        state["connection"] = "ERROR"
        state["last_error"] = str(exc)
        log.exception("Feed startup failed")


def update_feed_state():
    try:
        status = feed.get_status()

        state["connection"] = status.get(
            "connection",
            "UNKNOWN"
        )

        state["last_error"] = status.get(
            "last_error",
            ""
        )

    except Exception as exc:
        state["connection"] = "ERROR"
        state["last_error"] = str(exc)
        log.exception("Feed status update failed")


# --------------------------------------------------
# SCANNER
# --------------------------------------------------

def run_scan():
    try:
        result = scan_all(
            assets=SYMBOLS,
            feed=feed,
            period=PERIOD,
            top=len(SYMBOLS),
            engine="hybrid",
            include_neutral=True
        )

        results = result.get("results", [])

        ready = 0
        waiting = 0

        with lock:
            for item in results:

                symbol = item.get("symbol", "")
                signal = item.get("signal", "WAIT")
                score = int(item.get("confidence", 0) or 0)

                # Quality safety filter
                if signal in ("UP", "DOWN") and score < MIN_SIGNAL_SCORE:
                    signal = "WAIT"

                if signal in ("UP", "DOWN"):
                    ready += 1
                else:
                    waiting += 1

                market = dict(item)
                market["signal"] = signal
                market["status"] = (
                    "STRONG" if signal in ("UP", "DOWN") and score >= 90
                    else "CONFIRMED" if signal in ("UP", "DOWN")
                    else "WAIT"
                )

                state["markets"][symbol] = market

                # Avoid repeated signal for same candle
                if signal in ("UP", "DOWN"):
                    rows = feed.get_candles(
                        symbol,
                        period=PERIOD,
                        limit=1,
                        completed_only=True
                    )

                    candle_timestamp = None

                    if rows:
                        row = rows[-1]
                        if isinstance(row, dict):
                            candle_timestamp = row.get(
                                "timestamp",
                                row.get("time")
                            )
                        else:
                            candle_timestamp = row[0]

                    signal_key = (
                        symbol,
                        candle_timestamp
                    )

                    if (
                        candle_timestamp is not None
                        and last_signal_candle.get(symbol) != signal_key
                    ):
                        entry = {
                            "symbol": symbol,
                            "signal": signal,
                            "confidence": score,
                            "reason": market.get("reason", ""),
                            "timestamp": int(time.time()),
                            "candle_timestamp": candle_timestamp
                        }

                        history.appendleft(entry)
                        last_signal_candle[symbol] = signal_key

            state["scanned"] = len(results)
            state["ready"] = ready
            state["waiting"] = waiting
            state["last_scan"] = int(time.time())
            state["history"] = list(history)

            state["candles"] = sum(
                int(x.get("candles", 0) or 0)
                for x in state["markets"].values()
            )

    except Exception as exc:
        state["last_error"] = str(exc)
        log.exception("Scanner failed")


# --------------------------------------------------
# BACKGROUND WORKER
# --------------------------------------------------

worker_running = False
worker_lock = threading.Lock()


def background_worker():
    global worker_running

    with worker_lock:
        if worker_running:
            return
        worker_running = True

    log.info("QX background worker started")

    while True:
        try:
            update_feed_state()
            run_scan()

        except Exception as exc:
            state["last_error"] = str(exc)
            log.exception("Background worker error")

        time.sleep(SCAN_INTERVAL)


def start_background_worker():
    thread = threading.Thread(
        target=background_worker,
        daemon=True,
        name="QXBackgroundWorker"
    )
    thread.start()


# --------------------------------------------------
# API
# --------------------------------------------------

@app.route("/health")
def health():
    return jsonify({
        "status": "ok",
        "service": state["service"]
    })


@app.route("/api/state")
def api_state():
    update_feed_state()

    with lock:
        response = dict(state)
        response["markets"] = dict(state["markets"])
        response["history"] = list(history)

    return jsonify(response)


@app.route("/api/scan")
def api_scan():
    run_scan()

    with lock:
        return jsonify({
            "markets": dict(state["markets"]),
            "ready": state["ready"],
            "waiting": state["waiting"],
            "scanned": state["scanned"]
        })


@app.route("/api/history")
def api_history():
    with lock:
        return jsonify(list(history))


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get(
        "symbol",
        SYMBOLS[0]
    )

    limit = request.args.get(
        "limit",
        default=100,
        type=int
    )

    if symbol not in SYMBOLS:
        return jsonify({"error": "Unknown symbol"}), 400

    limit = max(1, min(limit, 500))

    try:
        rows = feed.get_candles(
            symbol,
            period=PERIOD,
            limit=limit,
            completed_only=True
        )

        output = []

        for row in rows:
            if isinstance(row, dict):
                output.append(row)
            else:
                output.append({
                    "timestamp": row[0],
                    "open": row[1],
                    "close": row[2],
                    "high": row[3],
                    "low": row[4]
                })

        return jsonify({
            "symbol": symbol,
            "candles": output,
            "count": len(output)
        })

    except Exception as exc:
        log.exception("Candle API failed")
        return jsonify({"error": str(exc)}), 500


# --------------------------------------------------
# BASIC MOBILE DASHBOARD
# --------------------------------------------------

HTML = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT PREMIUM</title>
<style>
body {
    margin:0;
    padding:18px;
    background:#080d18;
    color:#fff;
    font-family:Arial,sans-serif;
}
.container {
    max-width:900px;
    margin:auto;
}
.card {
    background:#121c2e;
    border:1px solid #263750;
    border-radius:14px;
    padding:16px;
    margin:12px 0;
}
h1 { color:#45d6ff; }
button,select {
    width:100%;
    padding:14px;
    border:0;
    border-radius:9px;
    margin-top:10px;
    font-size:16px;
}
button {
    background:#087eaa;
    color:white;
    font-weight:bold;
}
.up {color:#28e69a;}
.down {color:#ff647b;}
.wait {color:#ffc85b;}
.small {color:#9eb2ce;font-size:13px;}
</style>
</head>
<body>
<div class="container">
<h1>QX QUANT</h1>
<p class="small">PREMIUM AI SIGNAL CENTER · M1 OTC</p>

<div class="card">
<div id="connection">CONNECTION: LOADING</div>
<div id="overview"></div>
</div>

<div class="card">
<h3>SELECT TRADING PAIR</h3>
<select id="pair">
<option>AUDCHF_otc</option>
<option>USDBDT_otc</option>
<option>EURUSD_otc</option>
<option>GBPUSD_otc</option>
<option>USDJPY_otc</option>
</select>
<div id="latest"></div>
<button onclick="generate()">START / GENERATE SIGNAL</button>
</div>

<div class="card">
<h3>OTC MARKET PAIRS</h3>
<div id="markets"></div>
</div>

<div class="card">
<h3>SIGNAL HISTORY</h3>
<div id="history"></div>
</div>

<p class="small">
Signal only. No broker login. No auto trading.
Technical score is not a guaranteed win probability.
</p>
</div>

<script>
async function loadState(){
 try {
  const r=await fetch('/api/state');
  const d=await r.json();

  document.getElementById('connection').textContent =
    'CONNECTION: '+d.connection;

  document.getElementById('overview').textContent =
    'Candles: '+d.candles+
    ' | Ready: '+d.ready+
    ' | Waiting: '+d.waiting+
    ' | Ticks: '+d.ticks;

  const markets=d.markets || {};
  let html='';

  for(const s of d.catalogue){
   const m=markets[s] || {};
   const sig=m.signal || 'WAIT';
   const cls=sig==='UP'?'up':sig==='DOWN'?'down':'wait';

   html += '<div class="card"><b>'+s+'</b><h2 class="'+cls+'">'+
     sig+'</h2><div>Confidence: '+(m.confidence||0)+
     '%</div><div class="small">'+
     (m.reason||'Waiting for candles')+
     '</div><div class="small">Candles: '+(m.candles||0)+
     '</div></div>';
  }

  document.getElementById('markets').innerHTML=html;

  const selected=document.getElementById('pair').value;
  const m=markets[selected] || {};

  document.getElementById('latest').innerHTML =
    '<h2 class="'+(m.signal==='UP'?'up':m.signal==='DOWN'?'down':'wait')+'">'+
    (m.signal||'WAIT')+'</h2>'+
    '<p>Confidence: '+(m.confidence||0)+'%</p>'+
    '<p class="small">'+(m.reason||'Waiting for data')+'</p>';

  let hist='';
  for(const h of (d.history||[]).slice(0,20)){
   hist += '<p>'+h.symbol+' — '+h.signal+
   ' — '+h.confidence+'%</p>';
  }
  document.getElementById('history').innerHTML =
    hist || '<p class="small">No confirmed signals yet</p>';

 } catch(e){
  document.getElementById('connection').textContent =
    'CONNECTION: ERROR';
 }
}

async function generate(){
 await fetch('/api/scan');
 await loadState();
}

document.getElementById('pair').addEventListener('change',loadState);
loadState();
setInterval(loadState,5000);
</script>
</body>
</html>
"""


@app.route("/")
def dashboard():
    return render_template_string(HTML)


# --------------------------------------------------
# STARTUP
# --------------------------------------------------

if __name__ == "__main__":
    start_feed()
    start_background_worker()

    log.info("QX QUANT PREMIUM DASHBOARD STARTED")

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )