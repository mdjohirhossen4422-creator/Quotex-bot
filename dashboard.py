import os
import logging
import threading
import time

from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS
from scan import scan_all

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QXDashboard")

app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

store = CandleStore()
feed = MultiFeed(
    assets=SYMBOLS,
    periods=[PERIOD],
    store=store
)

state_lock = threading.RLock()

state = {
    "service": "QX QUANT",
    "connection": "DISCONNECTED",
    "venue": os.getenv("OTCHARTS_VENUE", "quotex"),
    "candles": 0,
    "ticks": 0,
    "catalogue": SYMBOLS,
    "markets": {},
    "last_scan": None,
    "last_error": None,
    "busy": False
}


def scan_loop():
    while True:
        try:
            with state_lock:
                state["busy"] = True

            report = scan_all(
                assets=SYMBOLS,
                feed=store,
                period=PERIOD,
                top=100,
                engine="hybrid",
                include_neutral=True
            )

            markets = {
                item["symbol"]: item
                for item in report["results"]
            }

            with state_lock:
                state["markets"] = markets
                state["candles"] = store.count()
                state["ticks"] = store.tick_count
                state["connection"] = feed.connection
                state["last_scan"] = time.time()
                state["last_error"] = feed.last_error

        except Exception as exc:
            log.exception("Scanner loop failed")
            with state_lock:
                state["last_error"] = str(exc)

        finally:
            with state_lock:
                state["busy"] = False

        time.sleep(SCAN_INTERVAL)


@app.route("/")
def home():
    return render_template_string("""
<!doctype html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="5">
<title>QX QUANT</title>
<style>
body {
    background:#101522;color:white;
    font-family:Arial;margin:0;padding:18px;
}
h1 {text-align:center;color:#58c7ff}
.info {text-align:center;color:#bbb;margin:12px}
.grid {
    display:grid;
    grid-template-columns:repeat(auto-fit,minmax(145px,1fr));
    gap:12px;
}
.card {
    background:#1c2638;border-radius:14px;
    padding:16px;text-align:center;
}
.signal {
    font-size:35px;font-weight:bold;
    padding:12px;border-radius:10px;
}
.UP {background:#075c37;color:#5cffad}
.DOWN {background:#742424;color:#ff9292}
.WAIT {background:#454b57;color:#fff}
.ERROR {background:#703d16;color:#ffd08a}
button {
    background:#1677d2;color:white;border:0;
    padding:17px;border-radius:12px;
    font-size:20px;width:100%;margin:18px 0;
}
small {color:#aaa}
</style>
</head>
<body>
<h1>QX QUANT</h1>
<div class="info">OTC M1 • SIGNAL ONLY • NO AUTO TRADING</div>
<div class="info" id="connection">Loading...</div>
<button onclick="scanNow()">⭐ START / GENERATE</button>
<div class="grid" id="markets"></div>
<script>
async function loadState(){
    try {
        const r=await fetch('/api/state');
        const d=await r.json();
        document.getElementById('connection').innerText =
            'Connection: '+d.connection+
            ' | Candles: '+d.candles+
            ' | Ticks: '+d.ticks;

        let html='';
        for(const s of d.catalogue){
            const m=d.markets[s] || {};
            const sig=m.signal || 'WAIT';
            html += `
            <div class="card">
              <h3>${s}</h3>
              <div class="signal ${sig}">${sig}</div>
              <p>Confidence: ${Math.round((m.confidence||0)*100)}%</p>
              <small>${m.reason || 'Waiting for data'}</small>
              <p><small>Candles: ${m.candles||0}</small></p>
            </div>`;
        }
        document.getElementById('markets').innerHTML=html;
    } catch(e) {
        document.getElementById('connection').innerText='Dashboard error';
    }
}
async function scanNow(){
    await fetch('/api/scan',{method:'POST'});
    loadState();
}
loadState();
</script>
</body>
</html>
""")


@app.route("/api/state")
def api_state():
    with state_lock:
        return jsonify(dict(state))


@app.route("/api/scan", methods=["POST"])
def api_scan():
    try:
        report = scan_all(
            assets=SYMBOLS,
            feed=store,
            period=PERIOD,
            include_neutral=True
        )

        markets = {
            item["symbol"]: item
            for item in report["results"]
        }

        with state_lock:
            state["markets"] = markets
            state["candles"] = store.count()
            state["last_scan"] = time.time()

        return jsonify(report)

    except Exception as exc:
        log.exception("Manual scan failed")
        return jsonify({"error": str(exc)}), 500


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


def start_services():
    feed.start()

    threading.Thread(
        target=scan_loop,
        daemon=True
    ).start()


if __name__ == "__main__":
    start_services()
    app.run(
        host="0.0.0.0",
        port=PORT,
        threaded=True
    )