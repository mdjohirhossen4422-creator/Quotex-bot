#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging
from collections import deque

from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore, MultiFeed, TARGET_PAIRS
from scan import analyze_pair

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)

log = logging.getLogger("QXDashboard")
app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))

store = CandleStore()
feed = MultiFeed(assets=TARGET_PAIRS, periods=[60])

lock = threading.RLock()
scan_lock = threading.Lock()
scan_event = threading.Event()

state = {
    "running": True,
    "busy": False,
    "connection": "CONNECTING",
    "engine": "30 SCANNER + 70 CONFIRMATION",
    "timeframe": "M1",
    "sensor_count": 100,
    "scanner_count": 30,
    "confirmation_count": 70,
    "last_scan": None,
    "message": "STARTING FEED",
    "pairs": {},
    "history": deque(maxlen=60)
}

for pair in TARGET_PAIRS:
    state["pairs"][pair] = {
        "pair": pair,
        "signal": "WAIT",
        "status": "WAIT",
        "confidence": 0,
        "candles": 0,
        "scanner_up": 0,
        "scanner_down": 0,
        "confirmation_up": 0,
        "confirmation_down": 0,
        "rsi": None,
        "reason": "Waiting for real market data"
    }


def request_auto_scan(pair, candle):
    with lock:
        state["message"] = (
            pair + " M1 candle closed — analyzing next candle"
        )
    scan_event.set()


feed.on_closed = request_auto_scan


def perform_scan():
    if not scan_lock.acquire(blocking=False):
        return

    try:
        with lock:
            state["busy"] = True
            state["message"] = "ANALYZING MARKET"

        results = {}

        for pair in TARGET_PAIRS:
            result = analyze_pair(pair, store)
            results[pair] = result

        with lock:
            state["pairs"].update(results)
            state["last_scan"] = int(time.time())

            state["history"].appendleft({
                "time": time.strftime("%H:%M:%S"),
                "results": {
                    pair: {
                        "signal": data.get("signal", "WAIT"),
                        "confidence": data.get("confidence", 0),
                        "candles": data.get("candles", 0)
                    }
                    for pair, data in results.items()
                }
            })

            state["message"] = "SCAN COMPLETE"

    except Exception as exc:
        with lock:
            state["message"] = "SCAN ERROR: " + str(exc)
        log.exception("Scan worker error")

    finally:
        with lock:
            state["busy"] = False
        scan_lock.release()


def scan_worker():
    while True:
        scan_event.wait()
        scan_event.clear()
        perform_scan()


def connection_worker():
    while True:
        try:
            status = feed.status()
            error = str(status.get("last_error") or "")

            if status.get("feed_blocked") or "403" in error or "Forbidden" in error:
                connection = "BLOCKED"
            elif feed.connected:
                connection = "CONNECTED"
            else:
                connection = "CONNECTING"

            with lock:
                state["connection"] = connection

                if connection == "BLOCKED":
                    state["message"] = (
                        "FEED BLOCKED — WAITING FOR VALID DATA"
                    )

        except Exception:
            log.exception("Connection status error")

        time.sleep(3)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "QX QUANT 100 AI ULTRA"
    })


@app.route("/api/state")
def api_state():
    with lock:
        result = dict(state)
        result["history"] = list(state["history"])
        result["pairs"] = {
            pair: dict(data)
            for pair, data in state["pairs"].items()
        }
        result["connection"] = state["connection"]

    try:
        status = feed.status()
        result["feed_diagnostics"] = status
        result["database_candles"] = store.count()
        result["ticks"] = store.total_ticks()

        candle_status = {}
        chart_data = {}

        for pair in TARGET_PAIRS:
            completed = store.get_candles(pair, 60, 300, True)
            current = store.current_candle(pair, 60)

            candle_status[pair] = {
                "completed": len(completed),
                "count": len(completed),
                "current": current
            }

            chart_data[pair] = store.get_candles(
                pair, 60, 24, completed_only=False
            )

        result["candle_status"] = candle_status
        result["chart_data"] = chart_data

    except Exception as exc:
        log.exception("State endpoint error")
        result["api_error"] = str(exc)

    return jsonify(result)


@app.route("/api/scan", methods=["POST"])
def api_scan():
    if scan_lock.locked():
        return jsonify({
            "ok": False,
            "message": "Scan already running"
        }), 409

    scan_event.set()

    return jsonify({
        "ok": True,
        "message": "Scan requested"
    })


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#080e1c">

<title>QX QUANT 100 AI ULTRA</title>

<style>
:root {
    --bg:#080e1c;
    --panel:#101a2e;
    --panel2:#15223a;
    --border:#253653;
    --text:#f4f7ff;
    --muted:#91a4c2;
    --blue:#397cff;
    --green:#22db91;
    --red:#ff536d;
    --yellow:#ffca68;
}

* {
    box-sizing:border-box;
}

body {
    margin:0;
    background:
      radial-gradient(ellipse at top,#16294b 0%,transparent 48%),
      var(--bg);
    color:var(--text);
    font-family:Arial,sans-serif;
}

.wrap {
    max-width:1050px;
    margin:auto;
    padding:16px;
}

.header {
    background:linear-gradient(135deg,#152746,#10192c);
    border:1px solid var(--border);
    border-radius:20px;
    padding:20px;
    box-shadow:0 15px 40px #0005;
}

.brand {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:10px;
}

.brand h1 {
    font-size:21px;
    margin:0;
    letter-spacing:1px;
}

.tagline {
    color:var(--muted);
    font-size:11px;
    margin-top:9px;
    letter-spacing:1.4px;
}

.badge {
    padding:7px 11px;
    border-radius:20px;
    background:#243654;
    color:#c9dcff;
    font-size:10px;
    font-weight:bold;
}

.statusbar {
    display:flex;
    flex-wrap:wrap;
    gap:8px;
    margin-top:18px;
}

.status {
    padding:8px 12px;
    border:1px solid var(--border);
    background:#0b1425;
    border-radius:10px;
    font-size:11px;
    color:#b8c9e5;
}

.status.CONNECTED {
    color:var(--green);
}

.status.BLOCKED {
    color:var(--red);
}

.start {
    width:100%;
    margin-top:18px;
    padding:18px;
    background:linear-gradient(110deg,#2368e9,#5193ff);
    color:white;
    border:0;
    border-radius:14px;
    font-size:17px;
    font-weight:900;
    letter-spacing:1px;
    cursor:pointer;
    box-shadow:0 8px 25px #2368e944;
}

.start:disabled {
    opacity:.55;
}

.message {
    margin-top:12px;
    color:var(--muted);
    font-size:12px;
    line-height:1.6;
}

.section-title {
    font-size:13px;
    letter-spacing:1.4px;
    color:#b6c8e7;
    margin:24px 2px 12px;
    font-weight:bold;
}

.grid {
    display:grid;
    grid-template-columns:repeat(2,minmax(0,1fr));
    gap:14px;
}

.card {
    background:linear-gradient(145deg,var(--panel),#0d1729);
    border:1px solid var(--border);
    border-radius:19px;
    padding:18px;
    min-width:0;
    box-shadow:0 8px 25px #0003;
}

.pairname {
    font-size:13px;
    font-weight:bold;
    color:#a9bfdf;
    letter-spacing:1px;
}

.signal {
    font-size:49px;
    font-weight:1000;
    margin:12px 0;
    letter-spacing:2px;
}

.UP {
    color:var(--green);
    text-shadow:0 0 25px #22db9144;
}

.DOWN {
    color:var(--red);
    text-shadow:0 0 25px #ff536d44;
}

.WAIT {
    color:var(--yellow);
}

.metrics {
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:9px;
    margin-top:15px;
}

.metric {
    padding:12px;
    border-radius:12px;
    background:var(--panel2);
}

.metric span {
    display:block;
    color:var(--muted);
    font-size:10px;
    margin-bottom:7px;
}

.metric strong {
    font-size:16px;
}

.progress {
    height:7px;
    background:#27354c;
    border-radius:10px;
    margin-top:10px;
    overflow:hidden;
}

.progress div {
    height:100%;
    background:linear-gradient(90deg,#2978ff,#3fe0ad);
    width:0%;
}

.reason {
    color:var(--muted);
    font-size:11px;
    line-height:1.6;
    margin-top:13px;
    min-height:30px;
}

.chartbox {
    background:#0b1425;
    border:1px solid var(--border);
    border-radius:13px;
    padding:12px;
    margin-top:14px;
    overflow:hidden;
}

canvas {
    display:block;
    width:100%;
    height:115px;
}

.info-grid {
    display:grid;
    grid-template-columns:repeat(3,1fr);
    gap:10px;
}

.info {
    background:var(--panel2);
    border-radius:12px;
    padding:13px 9px;
    text-align:center;
}

.info strong {
    display:block;
    font-size:20px;
    margin-bottom:5px;
}

.info span {
    color:var(--muted);
    font-size:10px;
}

.diagline {
    padding:10px 0;
    border-bottom:1px solid var(--border);
    display:flex;
    justify-content:space-between;
    gap:10px;
    font-size:12px;
}

.diagline:last-child {
    border:0;
}

.diagline span {
    color:var(--muted);
}

.historyitem {
    border-bottom:1px solid var(--border);
    padding:12px 0;
    font-size:11px;
    color:#c0cfe5;
    line-height:1.7;
}

.historyitem:last-child {
    border:0;
}

.warning {
    border:1px solid #725b2b;
    background:#302718;
    color:#ffd98a;
    border-radius:13px;
    padding:13px;
    font-size:11px;
    line-height:1.6;
    margin-top:16px;
}

.footer {
    text-align:center;
    color:#7387a7;
    font-size:10px;
    padding:20px 5px;
    line-height:1.7;
}

@media(max-width:600px) {
    .wrap {padding:11px}
    .grid {grid-template-columns:1fr}
    .header {padding:16px}
    .brand h1 {font-size:18px}
    .signal {font-size:54px}
    .info-grid {gap:6px}
    .card {padding:16px}
}
</style>
</head>

<body>
<div class="wrap">

<header class="header">
    <div class="brand">
        <h1>⚡ QX QUANT ULTRA</h1>
        <span class="badge">100 SENSOR</span>
    </div>

    <div class="tagline">
        OTC MARKET INTELLIGENCE • M1 NEXT CANDLE
    </div>

    <div class="statusbar">
        <span class="status" id="conn">CONNECTING</span>
        <span class="status">TIMEFRAME: M1</span>
        <span class="status">SIGNAL ONLY</span>
    </div>

    <button class="start" id="start" onclick="scanNow()">
        ⭐ START / GENERATE
    </button>

    <div class="message" id="msg">
        Initializing market feed...
    </div>
</header>

<div class="section-title">MARKET SIGNALS</div>
<div class="grid" id="pairs"></div>

<div class="section-title">AI ENGINE OVERVIEW</div>
<div class="card">
    <div class="info-grid">
        <div class="info">
            <strong>30</strong>
            <span>SCANNER VOTES</span>
        </div>
        <div class="info">
            <strong>70</strong>
            <span>CONFIRMATION VOTES</span>
        </div>
        <div class="info">
            <strong>100</strong>
            <span>TOTAL VOTES</span>
        </div>
    </div>
</div>

<div class="section-title">LIVE FEED DIAGNOSTICS</div>
<div class="card">
    <div class="diagline">
        <span>Provider</span>
        <strong id="provider">Unknown</strong>
    </div>
    <div class="diagline">
        <span>Database candles</span>
        <strong id="db">0</strong>
    </div>
    <div class="diagline">
        <span>Received ticks</span>
        <strong id="ticks">0</strong>
    </div>
    <div class="diagline">
        <span>Feed status</span>
        <strong id="feedstatus">Waiting</strong>
    </div>
    <div class="diagline">
        <span>Last error</span>
        <strong id="error">None</strong>
    </div>
</div>

<div class="section-title">RECENT SCAN HISTORY</div>
<div class="card" id="history">
    <div class="reason">No scans yet.</div>
</div>

<div class="warning">
    ⚠ Technical estimates only. Vote agreement is not a guaranteed
    win probability. External public feed prices may not match
    Quotex OTC prices. No automatic trading.
</div>

<div class="footer">
    QX QUANT 100 AI ULTRA<br>
    M1 SIGNAL DASHBOARD • SIGNAL ONLY
</div>

</div>

<script>
function esc(v) {
    return String(v ?? "").replace(/[&<>"']/g, c => ({
        "&":"&amp;",
        "<":"&lt;",
        ">":"&gt;",
        '"':"&quot;",
        "'":"&#39;"
    })[c]);
}

function drawChart(canvas, candles) {
    if (!canvas) return;

    const ctx = canvas.getContext("2d");
    const w = canvas.width = canvas.clientWidth * 2;
    const h = canvas.height = canvas.clientHeight * 2;

    ctx.clearRect(0,0,w,h);

    if (!Array.isArray(candles) || !candles.length) {
        ctx.fillStyle = "#91a4c2";
        ctx.font = "22px Arial";
        ctx.fillText("Waiting for candle data", 15, h/2);
        return;
    }

    const valid = candles.filter(c =>
        Number(c.high) > 0 &&
        Number(c.low) > 0 &&
        Number(c.open) > 0 &&
        Number(c.close) > 0
    );

    if (!valid.length) return;

    const max = Math.max(...valid.map(c => Number(c.high)));
    const min = Math.min(...valid.map(c => Number(c.low)));
    const range = max - min || 1;
    const step = w / valid.length;

    valid.forEach((c,i) => {
        const x = i * step + step/2;
        const open = Number(c.open);
        const close = Number(c.close);
        const high = Number(c.high);
        const low = Number(c.low);

        const y = v => h - ((v-min)/range) * (h-20) - 10;

        const color = close >= open ? "#22db91" : "#ff536d";

        ctx.strokeStyle = color;
        ctx.fillStyle = color;
        ctx.lineWidth = 2;

        ctx.beginPath();
        ctx.moveTo(x,y(high));
        ctx.lineTo(x,y(low));
        ctx.stroke();

        const top = Math.min(y(open),y(close));
        const body = Math.max(3,Math.abs(y(open)-y(close)));

        ctx.fillRect(
            x-step*.25,
            top,
            step*.5,
            body
        );
    });
}

function renderPair(pair,d,cs,chart) {
    const signal = ["UP","DOWN"].includes(d.signal)
        ? d.signal : "WAIT";

    const confidence = Math.max(
        0,Math.min(100,Number(d.confidence)||0)
    );

    const current = cs.current;
    const count = Number(cs.completed ?? d.candles ?? 0);

    const box = document.createElement("div");
    box.className = "card";

    box.innerHTML = `
        <div class="pairname">${esc(pair)}</div>

        <div class="signal ${signal}">
            ${signal}
        </div>

        <div class="pairname">
            NEXT CANDLE • ${esc(d.status || "WAIT")}
        </div>

        <div class="progress">
            <div style="width:${confidence}%"></div>
        </div>

        <div class="metrics">
            <div class="metric">
                <span>VOTE AGREEMENT</span>
                <strong>${confidence.toFixed(1)}%</strong>
            </div>

            <div class="metric">
                <span>COMPLETED M1</span>
                <strong>${count} / 8</strong>
            </div>

            <div class="metric">
                <span>SCANNER UP / DOWN</span>
                <strong>${esc(d.scanner_up)}/${esc(d.scanner_down)}</strong>
            </div>

            <div class="metric">
                <span>CONFIRM UP / DOWN</span>
                <strong>${esc(d.confirmation_up)}/${esc(d.confirmation_down)}</strong>
            </div>

            <div class="metric">
                <span>RSI 7</span>
                <strong>${esc(d.rsi ?? "--")}</strong>
            </div>

            <div class="metric">
                <span>CURRENT CANDLE</span>
                <strong>${current ? "LIVE" : "WAIT"}</strong>
            </div>
        </div>

        <div class="chartbox">
            <div class="pairname">M1 CANDLE CHART</div>
            <canvas></canvas>
        </div>

        <div class="reason">${esc(d.reason || "Waiting for market data")}</div>
    `;

    drawChart(box.querySelector("canvas"),chart || []);
    return box;
}

async function refresh() {
    try {
        const response = await fetch("/api/state", {
            cache:"no-store"
        });

        if (!response.ok) {
            throw new Error("HTTP " + response.status);
        }

        const s = await response.json();

        const conn = document.getElementById("conn");
        conn.textContent = s.connection || "UNKNOWN";
        conn.className = "status " + (s.connection || "");

        document.getElementById("msg").textContent =
            (s.message || "") +
            " | Candles: " + (s.database_candles || 0) +
            " | Ticks: " + (s.ticks || 0);

        const root = document.getElementById("pairs");
        root.innerHTML = "";

        Object.keys(s.pairs || {}).forEach(pair => {
            const d = s.pairs[pair] || {};
            const cs = (s.candle_status || {})[pair] || {};
            const chart = (s.chart_data || {})[pair] || [];

            root.appendChild(renderPair(pair,d,cs,chart));
        });

        const f = s.feed_diagnostics || {};

        document.getElementById("provider").textContent =
            f.provider || "Unknown";

        document.getElementById("db").textContent =
            s.database_candles || 0;

        document.getElementById("ticks").textContent =
            s.ticks || 0;

        document.getElementById("feedstatus").textContent =
            f.state || (f.connected ? "CONNECTED" : "NOT CONNECTED");

        document.getElementById("error").textContent =
            f.last_error || "None";

        const history = s.history || [];

        document.getElementById("history").innerHTML =
            history.slice(0,12).map(item => {
                const details = Object.keys(item.results || {})
                    .map(pair => {
                        const r = item.results[pair];
                        return esc(pair) + ": " +
                            esc(r.signal) + " (" +
                            esc(r.confidence) + "%)";
                    }).join(" | ");

                return `<div class="historyitem">
                    ${esc(item.time)}<br>${details}
                </div>`;
            }).join("") || '<div class="reason">No scans yet.</div>';

    } catch(error) {
        document.getElementById("msg").textContent =
            "Dashboard error: " + error.message;
    }
}

async function scanNow() {
    const button = document.getElementById("start");
    button.disabled = true;
    button.textContent = "ANALYZING...";

    try {
        const response = await fetch("/api/scan", {
            method:"POST"
        });

        const data = await response.json();

        document.getElementById("msg").textContent =
            data.message || "Scan requested";

    } catch(error) {
        document.getElementById("msg").textContent =
            "Scan request failed: " + error.message;
    }

    setTimeout(() => {
        button.disabled = false;
        button.textContent = "⭐ START / GENERATE";
    },1800);

    refresh();
}

refresh();
setInterval(refresh,3000);
</script>
</body>
</html>
"""


_services_started = False
_services_lock = threading.Lock()


def start_services():
    global _services_started

    with _services_lock:
        if _services_started:
            return

        _services_started = True

    feed.start(store)

    threading.Thread(
        target=scan_worker,
        daemon=True,
        name="scan-worker"
    ).start()

    threading.Thread(
        target=connection_worker,
        daemon=True,
        name="connection-worker"
    ).start()

    log.info("QX QUANT 100 AI ULTRA started")
    scan_event.set()


start_services()


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )