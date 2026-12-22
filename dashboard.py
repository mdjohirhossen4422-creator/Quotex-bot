import os
import time
import threading
import logging
from collections import deque

from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS
from scan import scan_all


# ================= CONFIG =================

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QX_QUANT")

app = Flask(__name__)

store = CandleStore()

feed = MultiFeed(
    assets=SYMBOLS,
    periods=[PERIOD],
    store=store
)

lock = threading.RLock()
scan_lock = threading.Lock()

history = deque(maxlen=100)

state = {
    "service": "QX QUANT PREMIUM",
    "connection": "STARTING",
    "busy": False,
    "candles": 0,
    "ticks": 0,
    "catalogue": SYMBOLS,
    "markets": {},
    "last_error": None,
    "last_scan": 0,
    "scanned": 0,
    "ready": 0,
    "waiting": 0,
    "engine": "M1 HYBRID SCANNER",
    "timeframe": "M1"
}


# ================= HELPERS =================

def safe_count():
    try:
        return int(store.count())
    except Exception:
        return 0


def update_feed_state():
    with lock:
        state["connection"] = feed.connection
        state["last_error"] = feed.last_error
        state["candles"] = safe_count()
        state["ticks"] = feed.tick_count


def normalize_result(row):
    if not isinstance(row, dict):
        return None

    symbol = str(
        row.get("symbol")
        or row.get("asset")
        or ""
    )

    if not symbol:
        return None

    signal = str(row.get("signal", "WAIT")).upper()

    if signal not in ("UP", "DOWN", "WAIT"):
        signal = "WAIT"

    try:
        confidence = float(row.get("confidence", 0))
    except (TypeError, ValueError):
        confidence = 0

    # Scanner confidence is a fraction from 0 to 1.
    if 0 <= confidence <= 1:
        confidence *= 100

    confidence = max(0, min(100, round(confidence)))

    try:
        candles = int(row.get("candles", 0))
    except (TypeError, ValueError):
        candles = 0

    return {
        "symbol": symbol,
        "signal": signal,
        "confidence": confidence,
        "reason": str(row.get("reason", "")),
        "candles": candles,
        "status": str(row.get("status", "WAIT")),
        "fast_sma": row.get("fast_sma"),
        "slow_sma": row.get("slow_sma"),
        "momentum": row.get("momentum")
    }


def run_scan():
    if not scan_lock.acquire(blocking=False):
        return False

    try:
        with lock:
            state["busy"] = True

        report = scan_all(
            assets=SYMBOLS,
            feed=store,
            engine="hybrid",
            top=300,
            include_neutral=True,
            period=PERIOD
        )

        raw_results = report.get("results", [])
        results = []

        for item in raw_results:
            normalized = normalize_result(item)
            if normalized:
                results.append(normalized)

        market_map = {
            item["symbol"]: item
            for item in results
        }

        for symbol in SYMBOLS:
            if symbol not in market_map:
                market_map[symbol] = {
                    "symbol": symbol,
                    "signal": "WAIT",
                    "confidence": 0,
                    "reason": "Waiting for candle data",
                    "candles": 0,
                    "status": "WAIT"
                }

        ready = sum(
            1 for item in market_map.values()
            if item["signal"] in ("UP", "DOWN")
        )

        waiting = len(SYMBOLS) - ready

        with lock:
            state["markets"] = market_map
            state["scanned"] = len(results)
            state["ready"] = ready
            state["waiting"] = waiting
            state["last_scan"] = int(time.time())
            state["candles"] = safe_count()

            for item in results:
                if item["signal"] in ("UP", "DOWN"):
                    history.appendleft({
                        "time": time.strftime(
                            "%H:%M:%S",
                            time.gmtime()
                        ),
                        "symbol": item["symbol"],
                        "signal": item["signal"],
                        "confidence": item["confidence"]
                    })

        return True

    except Exception as exc:
        log.exception("Scanner error")

        with lock:
            state["last_error"] = "Scanner: " + str(exc)

        return False

    finally:
        with lock:
            state["busy"] = False

        scan_lock.release()


# ================= BACKGROUND WORKER =================

def background_worker():
    while True:
        try:
            update_feed_state()
            run_scan()
            update_feed_state()
        except Exception:
            log.exception("Background worker error")

        time.sleep(SCAN_INTERVAL)


def start_services():
    if not feed.running:
        feed.start()

    thread = threading.Thread(
        target=background_worker,
        daemon=True,
        name="QXDashboardWorker"
    )
    thread.start()


# ================= CANDLE DATA =================

def get_candle_rows(symbol, limit=100):
    try:
        rows = store.get_candles(
            symbol,
            period=PERIOD,
            limit=limit,
            completed_only=True
        )
    except TypeError:
        rows = store.get_candles(
            symbol,
            period=PERIOD,
            limit=limit
        )

    output = []

    for row in rows or []:
        try:
            if isinstance(row, dict):
                ts = row.get(
                    "timestamp",
                    row.get("time", row.get("t"))
                )
                op = row.get("open", row.get("o"))
                cl = row.get("close", row.get("c"))
                hi = row.get("high", row.get("h"))
                lo = row.get("low", row.get("l"))
            else:
                # CandleStore tuple:
                # timestamp, open, close, high, low
                ts, op, cl, hi, lo = row[:5]

            ts = int(float(ts))
            if ts > 10_000_000_000:
                ts //= 1000

            op = float(op)
            cl = float(cl)
            hi = float(hi)
            lo = float(lo)

            output.append({
                "time": ts,
                "open": op,
                "close": cl,
                "high": hi,
                "low": lo
            })

        except (TypeError, ValueError, IndexError):
            continue

    return output


# ================= API ROUTES =================

@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "QX QUANT PREMIUM"
    })


@app.route("/api/state")
def api_state():
    update_feed_state()

    with lock:
        result = dict(state)
        result["markets"] = dict(state["markets"])
        result["history"] = list(history)

    return jsonify(result)


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get(
        "symbol",
        SYMBOLS[0]
    )

    if symbol not in SYMBOLS:
        return jsonify({
            "ok": False,
            "error": "Unknown symbol"
        }), 400

    try:
        limit = int(request.args.get("limit", "100"))
    except ValueError:
        limit = 100

    limit = max(10, min(200, limit))

    rows = get_candle_rows(symbol, limit)

    return jsonify({
        "ok": True,
        "symbol": symbol,
        "period": "M1",
        "count": len(rows),
        "candles": rows
    })


@app.route("/api/scan", methods=["GET", "POST"])
def api_scan():
    success = run_scan()

    with lock:
        result = dict(state)

    result["scan_started"] = success

    return jsonify(result)


@app.route("/api/history")
def api_history():
    with lock:
        return jsonify(list(history))


# ================= PREMIUM DASHBOARD =================

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT PREMIUM</title>

<style>
:root {
    --bg: #080d18;
    --panel: #111a2b;
    --panel2: #17243a;
    --line: #263650;
    --text: #edf4ff;
    --muted: #91a2bc;
    --green: #12d99a;
    --red: #ff536c;
    --blue: #58a6ff;
    --gold: #f5c45b;
}

* { box-sizing: border-box; }

body {
    margin: 0;
    background:
        radial-gradient(ellipse at top, #172744 0%, #080d18 55%);
    color: var(--text);
    font-family: Arial, sans-serif;
    min-height: 100vh;
}

.container {
    max-width: 1100px;
    margin: auto;
    padding: 17px;
}

.header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    margin-bottom: 20px;
}

.brand {
    font-size: 23px;
    font-weight: 900;
    letter-spacing: 1px;
}

.brand span { color: var(--blue); }

.subtitle {
    color: var(--muted);
    font-size: 10px;
    margin-top: 5px;
    letter-spacing: 2px;
}

.pill {
    border: 1px solid #285a50;
    color: var(--green);
    background: #102c2b;
    border-radius: 30px;
    padding: 8px 12px;
    font-size: 11px;
    font-weight: bold;
}

.panel {
    background: linear-gradient(145deg, #142139, #0e1727);
    border: 1px solid var(--line);
    border-radius: 17px;
    padding: 16px;
    margin-bottom: 14px;
    box-shadow: 0 10px 30px #0003;
}

.section-title {
    font-size: 12px;
    color: var(--muted);
    font-weight: bold;
    letter-spacing: 1.4px;
    margin-bottom: 13px;
}

select {
    width: 100%;
    background: #0a1425;
    border: 1px solid #304461;
    border-radius: 11px;
    color: white;
    padding: 14px;
    font-size: 16px;
    outline: none;
}

.signal-box {
    text-align: center;
    padding: 20px 12px;
    border-radius: 15px;
    background: #0a1425;
    border: 1px solid #263b58;
    margin-top: 13px;
}

.signal {
    font-size: 55px;
    font-weight: 900;
    letter-spacing: 2px;
    margin: 8px 0;
}

.signal.UP { color: var(--green); }
.signal.DOWN { color: var(--red); }
.signal.WAIT { color: var(--gold); }

.confidence {
    font-size: 19px;
    font-weight: bold;
}

.reason {
    font-size: 12px;
    color: var(--muted);
    margin-top: 9px;
}

.start {
    width: 100%;
    border: 0;
    border-radius: 13px;
    padding: 17px;
    margin-top: 13px;
    font-size: 17px;
    font-weight: 900;
    color: #07121d;
    background: linear-gradient(100deg, #5cb8ff, #23e4b2);
    cursor: pointer;
    box-shadow: 0 5px 25px #22c6b533;
}

.start:disabled {
    opacity: .55;
    cursor: wait;
}

.grid {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 11px;
}

.metric {
    background: #0a1425;
    border: 1px solid #263650;
    border-radius: 13px;
    padding: 13px;
    min-width: 0;
}

.metric-label {
    color: var(--muted);
    font-size: 10px;
    letter-spacing: 1px;
}

.metric-value {
    font-size: 21px;
    font-weight: 800;
    margin-top: 8px;
    overflow-wrap: anywhere;
}

.pair-list {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 9px;
}

.pair {
    background: #0a1425;
    border: 1px solid #263650;
    border-radius: 11px;
    padding: 12px;
    cursor: pointer;
    color: white;
    text-align: left;
}

.pair.active {
    border-color: var(--blue);
    background: #132b49;
}

.pair-name {
    font-size: 12px;
    font-weight: bold;
}

.pair-signal {
    font-size: 19px;
    font-weight: 900;
    margin-top: 7px;
}

.UP-text { color: var(--green); }
.DOWN-text { color: var(--red); }
.WAIT-text { color: var(--gold); }

.chart-wrap {
    position: relative;
    width: 100%;
    height: 280px;
    background: #091321;
    border-radius: 12px;
    overflow: hidden;
}

canvas {
    width: 100%;
    height: 100%;
    display: block;
}

.chart-info {
    color: var(--muted);
    font-size: 11px;
    display: flex;
    justify-content: space-between;
    gap: 10px;
    margin-top: 11px;
}

.tick-status {
    background: #0a1425;
    border: 1px dashed #52627b;
    border-radius: 12px;
    padding: 16px;
    color: var(--gold);
    text-align: center;
    font-size: 13px;
    font-weight: bold;
}

.history-row {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    padding: 11px 0;
    border-bottom: 1px solid #263650;
    font-size: 12px;
}

.history-row:last-child { border: 0; }

.badge {
    font-weight: bold;
    padding: 5px 9px;
    border-radius: 7px;
    background: #19263a;
}

.footer {
    text-align: center;
    color: #71829d;
    font-size: 10px;
    padding: 18px 5px 30px;
    line-height: 1.8;
}

.error {
    color: var(--red);
    font-size: 11px;
    overflow-wrap: anywhere;
    margin-top: 10px;
}

@media (min-width: 700px) {
    .main-grid {
        display: grid;
        grid-template-columns: 1.1fr .9fr;
        gap: 14px;
        align-items: start;
    }
}

@media (max-width: 380px) {
    .brand { font-size: 19px; }
    .signal { font-size: 45px; }
    .pair-list { grid-template-columns: 1fr; }
}
</style>
</head>

<body>
<div class="container">

    <header class="header">
        <div>
            <div class="brand">QX <span>QUANT</span></div>
            <div class="subtitle">PREMIUM AI SIGNAL CENTER</div>
        </div>
        <div class="pill">● M1 OTC</div>
    </header>

    <div class="main-grid">
        <section>
            <div class="panel">
                <div class="section-title">SELECT TRADING PAIR</div>

                <select id="pairSelect" onchange="selectPair(this.value)">
                    <option value="AUDCHF_otc">AUDCHF OTC</option>
                    <option value="USDBDT_otc">USDBDT OTC</option>
                    <option value="EURUSD_otc">EURUSD OTC</option>
                    <option value="GBPUSD_otc">GBPUSD OTC</option>
                    <option value="USDJPY_otc">USDJPY OTC</option>
                </select>

                <div class="signal-box">
                    <div class="section-title">LATEST AI SIGNAL</div>
                    <div id="signal" class="signal WAIT">WAIT</div>
                    <div id="confidence" class="confidence">0% Agreement</div>
                    <div id="reason" class="reason">Waiting for market data</div>
                    <div id="signalCandles" class="reason">Candles: 0</div>
                </div>

                <button class="start" id="startBtn" onclick="startScan()">
                    ⭐ START / GENERATE SIGNAL
                </button>
            </div>

            <div class="panel">
                <div class="section-title">SYSTEM OVERVIEW</div>
                <div class="grid">
                    <div class="metric">
                        <div class="metric-label">CONNECTION</div>
                        <div class="metric-value" id="connection">...</div>
                    </div>
                    <div class="metric">
                        <div class="metric-label">TOTAL CANDLES</div>
                        <div class="metric-value" id="totalCandles">0</div>
                    </div>
                    <div class="metric">
                        <div class="metric-label">READY PAIRS</div>
                        <div class="metric-value" id="ready">0</div>
                    </div>
                    <div class="metric">
                        <div class="metric-label">WAITING PAIRS</div>
                        <div class="metric-value" id="waiting">5</div>
                    </div>
                </div>
            </div>

            <div class="panel">
                <div class="section-title">OTC MARKET PAIRS</div>
                <div class="pair-list" id="pairList"></div>
            </div>
        </section>

        <section>
            <div class="panel">
                <div class="section-title">M1 CANDLE CHART</div>
                <div class="chart-wrap">
                    <canvas id="chart"></canvas>
                </div>
                <div class="chart-info">
                    <span id="candleCount">Candles: 0</span>
                    <span id="lastPrice">Last: --</span>
                </div>
            </div>

            <div class="panel">
                <div class="section-title">LIVE TICK MONITOR</div>
                <div class="grid">
                    <div class="metric">
                        <div class="metric-label">TICK COUNT</div>
                        <div class="metric-value" id="tickCount">0</div>
                    </div>
                    <div class="metric">
                        <div class="metric-label">TICK PRICE</div>
                        <div class="metric-value">--</div>
                    </div>
                </div>
                <div class="tick-status" style="margin-top:12px">
                    WAITING FOR LIVE TICK FEED
                </div>
                <div class="reason">
                    Current REST candle provider does not supply a live tick stream.
                </div>
            </div>

            <div class="panel">
                <div class="section-title">SIGNAL HISTORY</div>
                <div id="history">
                    <div class="reason">No signal history yet.</div>
                </div>
            </div>

            <div class="panel">
                <div class="section-title">ENGINE STATUS</div>
                <div class="metric">
                    <div class="metric-label">SCANNER</div>
                    <div class="metric-value">M1 HYBRID</div>
                </div>
                <div class="reason" style="margin-top:12px">
                    Signal-only mode. No automatic trading.
                </div>
                <div id="error" class="error"></div>
            </div>
        </section>
    </div>

    <div class="footer">
        QX QUANT PREMIUM · OTC M1 SIGNAL ONLY<br>
        NO AUTO TRADING · CONFIDENCE IS NOT A GUARANTEE
    </div>
</div>

<script>
let selectedPair = "AUDCHF_otc";
let currentCandles = [];
let lastState = null;

function el(id) {
    return document.getElementById(id);
}

function signalClass(signal) {
    return ["UP", "DOWN"].includes(signal) ? signal : "WAIT";
}

function selectPair(pair) {
    selectedPair = pair;
    el("pairSelect").value = pair;
    renderPairs();
    loadCandles();
    renderSelectedSignal();
}

function renderSelectedSignal() {
    if (!lastState) return;

    const market = (lastState.markets || {})[selectedPair] || {};
    const signal = signalClass(market.signal);

    el("signal").textContent =
        signal === "UP" ? "UP ↑" :
        signal === "DOWN" ? "DOWN ↓" : "WAIT";

    el("signal").className = "signal " + signal;
    el("confidence").textContent =
        (market.confidence || 0) + "% Agreement";

    el("reason").textContent =
        market.reason || "Waiting for market data";

    el("signalCandles").textContent =
        "Candles: " + (market.candles || 0);
}

function renderPairs() {
    if (!lastState) return;

    const markets = lastState.markets || {};

    el("pairList").innerHTML =
        (lastState.catalogue || []).map(pair => {
            const market = markets[pair] || {};
            const signal = signalClass(market.signal);

            return `
                <button class="pair ${pair === selectedPair ? "active" : ""}"
                    onclick="selectPair('${pair}')">
                    <div class="pair-name">${pair}</div>
                    <div class="pair-signal ${signal}-text">${signal}</div>
                    <div class="reason">
                        ${market.confidence || 0}% agreement
                    </div>
                </button>
            `;
        }).join("");
}

function renderHistory() {
    const rows = (lastState && lastState.history) || [];

    if (!rows.length) {
        el("history").innerHTML =
            '<div class="reason">No signal history yet.</div>';
        return;
    }

    el("history").innerHTML = rows.slice(0, 15).map(item => {
        const signal = signalClass(item.signal);

        return `
            <div class="history-row">
                <span>${item.time || "--"} · ${item.symbol}</span>
                <span class="badge ${signal}-text">
                    ${signal} · ${item.confidence}%
                </span>
            </div>
        `;
    }).join("");
}

async function loadState() {
    try {
        const response = await fetch("/api/state", {
            cache: "no-store"
        });

        if (!response.ok) throw new Error("State API error");

        lastState = await response.json();

        el("connection").textContent =
            lastState.connection || "UNKNOWN";

        el("totalCandles").textContent =
            lastState.candles || 0;

        el("ready").textContent =
            lastState.ready || 0;

        el("waiting").textContent =
            lastState.waiting ?? 5;

        el("tickCount").textContent =
            lastState.ticks || 0;

        el("error").textContent =
            lastState.last_error || "";

        renderPairs();
        renderSelectedSignal();
        renderHistory();

    } catch (error) {
        el("connection").textContent = "OFFLINE";
        el("error").textContent = error.message;
    }
}

async function loadCandles() {
    try {
        const response = await fetch(
            "/api/candles?symbol=" +
            encodeURIComponent(selectedPair) +
            "&limit=100",
            {cache: "no-store"}
        );

        const data = await response.json();

        if (!data.ok) throw new Error(data.error || "Candle error");

        currentCandles = data.candles || [];

        el("candleCount").textContent =
            "Candles: " + currentCandles.length;

        const last = currentCandles[currentCandles.length - 1];

        el("lastPrice").textContent =
            last ? "Last: " + last.close : "Last: --";

        drawChart();

    } catch (error) {
        currentCandles = [];
        drawChart();
        el("candleCount").textContent = "Candle data unavailable";
    }
}

function drawChart() {
    const canvas = el("chart");
    const rect = canvas.getBoundingClientRect();

    if (!rect.width || !rect.height) return;

    const dpr = window.devicePixelRatio || 1;

    canvas.width = rect.width * dpr;
    canvas.height = rect.height * dpr;

    const ctx = canvas.getContext("2d");
    ctx.scale(dpr, dpr);

    const width = rect.width;
    const height = rect.height;

    ctx.clearRect(0, 0, width, height);

    ctx.strokeStyle = "#203047";
    ctx.lineWidth = 1;

    for (let i = 1; i <= 4; i++) {
        const y = height * i / 5;
        ctx.beginPath();
        ctx.moveTo(0, y);
        ctx.lineTo(width, y);
        ctx.stroke();
    }

    if (!currentCandles.length) {
        ctx.fillStyle = "#91a2bc";
        ctx.font = "13px Arial";
        ctx.textAlign = "center";
        ctx.fillText(
            "Waiting for M1 candles...",
            width / 2,
            height / 2
        );
        return;
    }

    const values = currentCandles.flatMap(c => [
        c.high,
        c.low
    ]);

    let min = Math.min(...values);
    let max = Math.max(...values);

    if (max === min) {
        max += 0.0001;
        min -= 0.0001;
    }

    const pad = (max - min) * 0.08;
    min -= pad;
    max += pad;

    const priceY = price =>
        height - ((price - min) / (max - min)) * height;

    const count = currentCandles.length;
    const gap = 3;
    const candleWidth = Math.max(
        2,
        Math.min(10, (width - 15) / count - gap)
    );

    const totalWidth = count * (candleWidth + gap);
    const startX = Math.max(4, width - totalWidth - 5);

    currentCandles.forEach((candle, index) => {
        const x = startX + index * (candleWidth + gap);

        const bullish = candle.close >= candle.open;
        const color = bullish ? "#12d99a" : "#ff536c";

        const highY = priceY(candle.high);
        const lowY = priceY(candle.low);
        const openY = priceY(candle.open);
        const closeY = priceY(candle.close);

        ctx.strokeStyle = color;
        ctx.fillStyle = color;
        ctx.lineWidth = 1.2;

        ctx.beginPath();
        ctx.moveTo(x + candleWidth / 2, highY);
        ctx.lineTo(x + candleWidth / 2, lowY);
        ctx.stroke();

        const bodyY = Math.min(openY, closeY);
        const bodyHeight = Math.max(
            1.5,
            Math.abs(closeY - openY)
        );

        ctx.fillRect(
            x,
            bodyY,
            candleWidth,
            bodyHeight
        );
    });
}

async function startScan() {
    const button = el("startBtn");

    button.disabled = true;
    button.textContent = "ANALYZING MARKET...";

    try {
        const response = await fetch("/api/scan", {
            method: "POST",
            cache: "no-store"
        });

        if (!response.ok) throw new Error("Scan request failed");

        await loadState();
        await loadCandles();

    } catch (error) {
        el("error").textContent = error.message;
    } finally {
        button.disabled = false;
        button.textContent = "⭐ START / GENERATE SIGNAL";
    }
}

async function refresh() {
    await loadState();
    await loadCandles();
}

refresh();

setInterval(loadState, 5000);
setInterval(loadCandles, 15000);

window.addEventListener("resize", drawChart);
</script>

</body>
</html>
"""


# ================= HOME =================

@app.route("/")
def home():
    return render_template_string(HTML)


# ================= START =================

if __name__ == "__main__":
    start_services()

    log.info("QX QUANT PREMIUM DASHBOARD STARTED")

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )