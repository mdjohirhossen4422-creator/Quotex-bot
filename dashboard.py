import os
import time
import logging
import threading

from flask import Flask, jsonify, render_template_string, request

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

PERIOD = 60
SCAN_INTERVAL = 5

app = Flask(__name__)

store = CandleStore()
feed = MultiFeed(
    assets=SYMBOLS,
    periods=[PERIOD],
    store=store
)

worker_lock = threading.RLock()
start_lock = threading.Lock()

state = {
    "connection": "DISCONNECTED",
    "last_error": "",
    "candles": 0,
    "ticks": 0,
    "markets": {},
    "signals": [],
    "last_scan": 0,
    "busy": False,
    "signal_count": 0
}

# Prevent duplicate signals for the same completed candle
last_signal_candle = {}


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

def get_candle_timestamp(asset):
    try:
        rows = feed.get_candles(
            asset,
            period=PERIOD,
            limit=3,
            completed_only=True
        )

        if not rows:
            return None

        last = rows[-1]

        if isinstance(last, dict):
            return last.get(
                "timestamp",
                last.get("time", last.get("ts"))
            )

        return last[0]

    except Exception:
        log.exception("Candle timestamp error: %s", asset)
        return None


def update_feed_state():
    try:
        status = feed.get_status()

        state["connection"] = status.get(
            "connection", "UNKNOWN"
        )

        state["last_error"] = status.get(
            "last_error", ""
        )

        state["candles"] = store.count(period=PERIOD)

        # OTCFeed is REST candle data, not a live tick feed.
        state["ticks"] = 0

    except Exception:
        log.exception("Feed state update failed")


# --------------------------------------------------
# SCANNER
# --------------------------------------------------

def run_scan():
    with worker_lock:
        if state["busy"]:
            return

        state["busy"] = True

    try:
        result = scan_all(
            assets=SYMBOLS,
            feed=feed,
            period=PERIOD,
            top=len(SYMBOLS),
            engine="hybrid",
            include_neutral=True
        )

        if not isinstance(result, dict):
            raise TypeError("scan_all must return a dictionary")

        results = result.get("results", [])

        updated = {}

        for item in results:
            if not isinstance(item, dict):
                continue

            asset = item.get("asset")

            if not asset:
                continue

            signal = str(item.get("signal", "WAIT")).upper()

            if signal not in ("UP", "DOWN"):
                signal = "WAIT"

            try:
                confidence = float(item.get("confidence", 0))
            except (TypeError, ValueError):
                confidence = 0

            if signal in ("UP", "DOWN") and confidence < 80:
                signal = "WAIT"

            item["signal"] = signal
            item["confidence"] = round(confidence, 1)

            updated[asset] = item

            if signal in ("UP", "DOWN"):
                candle_ts = item.get("candle_timestamp")

                if candle_ts is None:
                    candle_ts = get_candle_timestamp(asset)

                if candle_ts is not None:
                    previous = last_signal_candle.get(asset)

                    if previous != candle_ts:
                        last_signal_candle[asset] = candle_ts

                        signal_record = {
                            "asset": asset,
                            "signal": signal,
                            "confidence": round(confidence, 1),
                            "strength": (
                                "STRONG"
                                if confidence >= 90
                                else "NORMAL"
                            ),
                            "timestamp": int(time.time()),
                            "candle_timestamp": candle_ts
                        }

                        state["signals"].insert(0, signal_record)
                        state["signals"] = state["signals"][:100]
                        state["signal_count"] += 1

        state["markets"] = updated
        state["last_scan"] = int(time.time())

    except Exception:
        log.exception("Scanner error")

    finally:
        with worker_lock:
            state["busy"] = False


# --------------------------------------------------
# BACKGROUND WORKER
# --------------------------------------------------

def background_worker():
    log.info("Dashboard background worker started")

    while True:
        try:
            update_feed_state()
            run_scan()

        except Exception:
            # Prints the complete traceback in Render logs
            log.exception("Background worker error")

        time.sleep(SCAN_INTERVAL)


def start_workers():
    with start_lock:
        if not feed.running:
            feed.start()

        if not getattr(app, "_worker_started", False):
            thread = threading.Thread(
                target=background_worker,
                daemon=True,
                name="QXDashboardWorker"
            )
            thread.start()
            app._worker_started = True


# --------------------------------------------------
# API
# --------------------------------------------------

@app.route("/api/state")
def api_state():
    update_feed_state()

    return jsonify({
        **state,
        "catalogue": SYMBOLS,
        "api_keys": {
            "OTCFEED_API_KEY": bool(
                os.getenv("OTCFEED_API_KEY")
            ),
            "GEMINI_API_KEY": bool(
                os.getenv("GEMINI_API_KEY")
            ),
            "GROQ_API_KEY": bool(
                os.getenv("GROQ_API_KEY")
            ),
            "MISTRAL_API_KEY": bool(
                os.getenv("MISTRAL_API_KEY")
            ),
            "OPENROUTER_API_KEY": bool(
                os.getenv("OPENROUTER_API_KEY")
            )
        }
    })


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get(
        "symbol",
        SYMBOLS[0]
    )

    try:
        limit = int(request.args.get("limit", 100))
    except ValueError:
        limit = 100

    if symbol not in SYMBOLS:
        return jsonify({"error": "Unknown symbol"}), 400

    limit = max(1, min(limit, 500))

    rows = feed.get_candles(
        symbol,
        period=PERIOD,
        limit=limit,
        completed_only=False
    )

    candles = []

    for row in rows:
        if isinstance(row, dict):
            candles.append(row)
        else:
            candles.append({
                "timestamp": row[0],
                "open": row[1],
                "close": row[2],
                "high": row[3],
                "low": row[4]
            })

    return jsonify({
        "symbol": symbol,
        "candles": candles,
        "count": len(candles)
    })


@app.route("/api/scan", methods=["GET", "POST"])
def api_scan():
    run_scan()

    return jsonify({
        "success": True,
        "markets": state["markets"],
        "signals": state["signals"][:20]
    })


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


# --------------------------------------------------
# DASHBOARD UI
# --------------------------------------------------

HTML = """
<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT PREMIUM</title>

<style>
* { box-sizing:border-box; }

body {
    margin:0;
    padding:16px;
    background:#080d18;
    color:#eef3ff;
    font-family:Arial,sans-serif;
}

.container {
    max-width:850px;
    margin:auto;
}

.header {
    text-align:center;
    padding:20px 10px;
    border:1px solid #26344f;
    border-radius:16px;
    background:#101a2b;
    margin-bottom:15px;
}

.header h1 {
    margin:0;
    font-size:25px;
    letter-spacing:2px;
}

.header p {
    color:#8fa5c9;
    font-size:12px;
    letter-spacing:2px;
}

.status {
    background:#111c2e;
    border:1px solid #26344f;
    border-radius:12px;
    padding:13px;
    margin-bottom:15px;
    font-size:13px;
    line-height:1.8;
}

button {
    width:100%;
    padding:16px;
    border:0;
    border-radius:12px;
    background:#1769e0;
    color:white;
    font-weight:bold;
    font-size:16px;
    margin-bottom:16px;
}

.market {
    background:#111c2e;
    border:1px solid #26344f;
    border-radius:14px;
    padding:17px;
    margin-bottom:12px;
}

.market h3 {
    margin:0 0 12px;
    font-size:17px;
}

.signal {
    font-size:27px;
    font-weight:bold;
    margin:8px 0;
}

.up { color:#20d99a; }
.down { color:#ff6578; }
.wait { color:#ffc65a; }

.meta {
    color:#a4b4ce;
    font-size:13px;
    line-height:1.8;
}

.history {
    background:#111c2e;
    border:1px solid #26344f;
    border-radius:14px;
    padding:15px;
    margin-top:15px;
}

.history-item {
    padding:10px 0;
    border-bottom:1px solid #29354b;
    font-size:13px;
}

.small {
    color:#8294b3;
    font-size:11px;
    text-align:center;
    margin:18px 0;
}
</style>
</head>

<body>
<div class="container">

<div class="header">
    <h1>QX QUANT</h1>
    <p>PREMIUM AI SIGNAL CENTER</p>
    <b>M1 OTC SIGNAL ONLY • NO AUTO TRADING</b>
</div>

<div class="status">
    Connection: <b id="connection">LOADING</b><br>
    Total Candles: <b id="candles">0</b><br>
    Live Ticks: <b id="ticks">0</b><br>
    Signals Generated: <b id="signalcount">0</b><br>
    Last Scan: <b id="lastscan">--</b>
    <div id="error"></div>
</div>

<button onclick="manualScan()">START / GENERATE SIGNAL</button>

<div id="markets"></div>

<div class="history">
    <h3>RECENT SIGNALS</h3>
    <div id="history">No signals yet</div>
</div>

<div class="small">
    SIGNAL ONLY • NO BROKER LOGIN • NO AUTO TRADING
</div>

</div>

<script>
function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, c => ({
        "&":"&amp;",
        "<":"&lt;",
        ">":"&gt;",
        '"':"&quot;",
        "'":"&#39;"
    })[c]);
}

function signalClass(signal) {
    if (signal === "UP") return "up";
    if (signal === "DOWN") return "down";
    return "wait";
}

async function refresh() {
    try {
        const response = await fetch("/api/state");
        const data = await response.json();

        document.getElementById("connection").textContent =
            data.connection || "UNKNOWN";

        document.getElementById("candles").textContent =
            data.candles ?? 0;

        document.getElementById("ticks").textContent =
            data.ticks ?? 0;

        document.getElementById("signalcount").textContent =
            data.signal_count ?? 0;

        document.getElementById("lastscan").textContent =
            data.last_scan
                ? new Date(data.last_scan * 1000).toLocaleTimeString()
                : "--";

        document.getElementById("error").textContent =
            data.last_error || "";

        const markets = data.markets || {};

        document.getElementById("markets").innerHTML =
            (data.catalogue || []).map(symbol => {
                const item = markets[symbol] || {};
                const signal = item.signal || "WAIT";
                const confidence = item.confidence ?? 0;

                return `
                <div class="market">
                    <h3>${esc(symbol)}</h3>
                    <div class="signal ${signalClass(signal)}">
                        ${esc(signal)}
                    </div>
                    <div class="meta">
                        Confidence: ${esc(confidence)}%<br>
                        Candles: ${esc(item.candles ?? 0)}<br>
                        Reason: ${esc(item.reason || "Waiting for analysis")}
                    </div>
                </div>`;
            }).join("");

        const history = data.signals || [];

        document.getElementById("history").innerHTML =
            history.length
            ? history.map(item => `
                <div class="history-item">
                    <b>${esc(item.asset)}</b> —
                    <span class="${signalClass(item.signal)}">
                        ${esc(item.signal)}
                    </span>
                    ${esc(item.confidence)}%
                    <br>
                    <span class="meta">
                        ${new Date(item.timestamp * 1000).toLocaleString()}
                    </span>
                </div>
            `).join("")
            : "No signals yet";

    } catch (error) {
        document.getElementById("connection").textContent = "ERROR";
    }
}

async function manualScan() {
    const button = document.querySelector("button");
    button.disabled = true;
    button.textContent = "ANALYZING...";

    try {
        await fetch("/api/scan", {method:"POST"});
        await refresh();
    } finally {
        button.disabled = false;
        button.textContent = "START / GENERATE SIGNAL";
    }
}

refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>
"""


@app.route("/")
def dashboard():
    return render_template_string(HTML)


# --------------------------------------------------
# START
# --------------------------------------------------

if __name__ == "__main__":
    start_workers()

    port = int(os.getenv("PORT", "10000"))

    app.run(
        host="0.0.0.0",
        port=port,
        debug=False,
        use_reloader=False
    )