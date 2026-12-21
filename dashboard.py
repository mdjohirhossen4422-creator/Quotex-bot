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
    "message": "STARTING LIVE FEED",
    "pairs": {},
    "history": deque(maxlen=60)
}

for pair in TARGET_PAIRS:
    state["pairs"][pair] = {
        "signal": "WAIT",
        "confidence": 0,
        "candles": 0,
        "scanner_up": 0,
        "scanner_down": 0,
        "confirmation_up": 0,
        "confirmation_down": 0,
        "rsi": 50,
        "reasons": ["Waiting for live ticks"]
    }


def request_auto_scan(pair, candle):
    with lock:
        state["message"] = (
            "%s M1 candle closed; scanning next candle" % pair
        )

    scan_event.set()


feed.on_closed = request_auto_scan


def perform_scan():
    if not scan_lock.acquire(blocking=False):
        return

    try:
        with lock:
            state["busy"] = True
            state["message"] = "ANALYZING M1 CANDLES"

        results = {}

        for pair in TARGET_PAIRS:
            results[pair] = analyze_pair(pair, store)

        with lock:
            state["pairs"].update(results)
            state["last_scan"] = int(time.time())

            state["history"].appendleft({
                "time": time.strftime("%H:%M:%S"),
                "results": {
                    pair: {
                        "signal": data["signal"],
                        "confidence": data["confidence"],
                        "candles": data["candles"]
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
        status = feed.status()
        error = str(status.get("last_error") or "")

        if feed.connected:
            connection = "CONNECTED"
        elif "403" in error or "Forbidden" in error:
            connection = "BLOCKED"
        else:
            connection = "CONNECTING"

        with lock:
            state["connection"] = connection

            if connection == "BLOCKED":
                state["message"] = (
                    "FEED BLOCKED BY PROVIDER; NO LIVE SIGNAL"
                )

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

    status = feed.status()
    result["connection"] = state["connection"]
    result["database_candles"] = store.count()
    result["ticks"] = store.total_ticks()
    result["feed_diagnostics"] = status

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
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT 100 AI ULTRA</title>

<style>
* { box-sizing: border-box; }

body {
    margin: 0;
    background: #08111f;
    color: #edf4ff;
    font-family: Arial, sans-serif;
}

.wrap {
    max-width: 850px;
    margin: auto;
    padding: 15px;
}

.top, .card {
    background: #101d30;
    border: 1px solid #26364d;
    border-radius: 16px;
    padding: 16px;
}

h1 { font-size: 22px; margin: 0 0 8px; }

.muted, .small {
    color: #a9bbd3;
    font-size: 13px;
    line-height: 1.7;
}

.pill {
    display: inline-block;
    padding: 6px 10px;
    border-radius: 20px;
    background: #26364d;
    margin: 6px 4px 0 0;
    font-size: 12px;
}

.grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 12px;
    margin-top: 14px;
}

.pair { color: #a9bbd3; font-weight: bold; }

.signal {
    font-size: 46px;
    font-weight: 900;
    margin: 13px 0;
}

.UP { color: #39e28d; }
.DOWN { color: #ff6579; }
.WAIT { color: #ffd166; }

button {
    width: 100%;
    padding: 16px;
    border: 0;
    border-radius: 12px;
    background: #2376ee;
    color: white;
    font-weight: bold;
    font-size: 17px;
    margin-top: 14px;
}

button:disabled { opacity: .6; }

hr {
    border: 0;
    border-top: 1px solid #26364d;
    margin: 13px 0;
}

@media(max-width:520px) {
    .grid { grid-template-columns: 1fr; }
}
</style>
</head>

<body>
<div class="wrap">

<div class="top">
    <h1>QX QUANT 100 AI ULTRA</h1>
    <div class="muted">NEXT CANDLE ANALYSIS • M1 OTC</div>

    <span class="pill" id="conn">CONNECTING</span>
    <span class="pill">8 COMPLETED CANDLES</span>
    <span class="pill">SIGNAL ONLY</span>

    <button id="start" onclick="scanNow()">
        ⭐ START / GENERATE
    </button>

    <div class="small" id="msg">Starting feed...</div>
</div>

<div class="grid" id="pairs"></div>

<div class="card" style="margin-top:12px">
    <b>LIVE FEED DIAGNOSTICS</b>
    <div class="small" id="diag">Loading...</div>
</div>

<div class="card" style="margin-top:12px">
    <b>RECENT SCANS</b>
    <div class="small" id="history">No scans yet.</div>
</div>

<div class="small" style="padding:14px">
    Technical estimates only. Vote agreement is not win probability.
    No automatic trading. Public feed may not match Quotex prices.
</div>

</div>

<script>
function esc(v) {
    return String(v ?? "").replace(/[&<>"']/g, c => ({
        "&":"&amp;", "<":"&lt;", ">":"&gt;",
        '"':"&quot;", "'":"&#39;"
    })[c]);
}

async function refresh() {
    try {
        const response = await fetch("/api/state", {
            cache: "no-store"
        });

        const s = await response.json();

        document.getElementById("conn").textContent =
            s.connection;

        document.getElementById("msg").textContent =
            s.message + " | Candles: " + s.database_candles +
            " | Ticks: " + s.ticks;

        const root = document.getElementById("pairs");
        root.innerHTML = "";

        Object.keys(s.pairs).forEach(pair => {
            const d = s.pairs[pair];
            const cs = (s.candle_status || {})[pair] || {};
            const current = cs.current;

            const el = document.createElement("div");
            el.className = "card";

            el.innerHTML = `
                <div class="pair">${esc(pair)}</div>
                <div class="signal ${esc(d.signal)}">
                    ${esc(d.signal)}
                </div>
                <div class="small">
                    Vote agreement: ${esc(d.confidence)}%<br>
                    Completed candles: ${esc(d.candles)} / 8<br>
                    Current candle: ${current ? "LIVE" : "Waiting"}<br>
                    Scanner UP/DOWN:
                    ${esc(d.scanner_up)}/${esc(d.scanner_down)}<br>
                    Confirmation UP/DOWN:
                    ${esc(d.confirmation_up)}/${esc(d.confirmation_down)}<br>
                    RSI: ${esc(d.rsi)}
                </div>
                <hr>
                <div class="small">
                    ${(d.reasons || []).map(esc).join("<br>")}
                </div>
            `;

            root.appendChild(el);
        });

        const f = s.feed_diagnostics || {};
        document.getElementById("diag").textContent =
            "Provider: " + (f.provider || "Unknown") +
            " | Connected: " + (f.connected ? "YES" : "NO") +
            " | Ticks: " + (f.ticks_received || 0) +
            " | Closed candles: " + (f.closed_candles || 0) +
            " | Error: " + (f.last_error || "None");

        const history = s.history || [];

        document.getElementById("history").innerHTML =
            history.slice(0, 10).map(item => {
                const parts = Object.keys(item.results || {}).map(pair => {
                    const r = item.results[pair];

                    return esc(pair) + ": " + esc(r.signal) +
                        " (" + esc(r.confidence) + "%)";
                });

                return "<div>" + esc(item.time) +
                    " — " + parts.join(" | ") + "</div>";
            }).join("") || "No scans yet.";

    } catch (error) {
        document.getElementById("msg").textContent =
            "Dashboard error: " + error;
    }
}

async function scanNow() {
    const button = document.getElementById("start");
    button.disabled = true;

    try {
        const response = await fetch("/api/scan", {
            method: "POST"
        });

        const data = await response.json();

        document.getElementById("msg").textContent =
            data.message || "Scan requested";

    } catch (error) {
        document.getElementById("msg").textContent =
            "Scan request failed";
    }

    setTimeout(() => {
        button.disabled = false;
    }, 1500);

    refresh();
}

refresh();
setInterval(refresh, 3000);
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