#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import traceback

from collections import deque
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore, MultiFeed, TARGET_PAIRS
from scan import analyze_pair

app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))
SCAN_INTERVAL = 3

store = CandleStore()

feed = MultiFeed(
    assets=list(TARGET_PAIRS),
    periods=[60],
    store=store,
    wait_instruments=75,
    verbose=True,
    retry_seconds=15,
)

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
    "pairs": {},
    "last_scan": 0,
    "scan_count": 0,
    "error": "",
    "scan_message": "READY",
}

history = deque(maxlen=50)
last_history_signal = {}


def perform_scan():
    if not scan_lock.acquire(blocking=False):
        return False

    try:
        with lock:
            state["busy"] = True
            state["scan_message"] = "SCANNING"

        results = {}

        for pair in TARGET_PAIRS:
            candles = store.get_candles(
                pair,
                limit=300,
                period=60,
                completed_only=True,
            )

            result = analyze_pair(candles)
            result["pair"] = pair
            result["updated"] = int(time.time())

            results[pair] = result

            direction = result.get("direction", "WAIT")

            if direction in ("UP", "DOWN"):
                signature = (
                    direction,
                    result.get("confidence", 0),
                    result.get("candles", 0),
                )

                if last_history_signal.get(pair) != signature:
                    history.appendleft({
                        "pair": pair,
                        "direction": direction,
                        "confidence": result.get("confidence", 0),
                        "time": int(time.time()),
                    })
                    last_history_signal[pair] = signature
            else:
                last_history_signal.pop(pair, None)

        with lock:
            state["pairs"] = results
            state["connection"] = (
                "CONNECTED" if feed.connected else "DISCONNECTED"
            )
            state["last_scan"] = int(time.time())
            state["scan_count"] += 1
            state["error"] = feed.error or ""
            state["scan_message"] = "SCAN COMPLETE"

        return True

    except Exception as exc:
        traceback.print_exc()

        with lock:
            state["error"] = str(exc)
            state["scan_message"] = "SCAN ERROR"

        return False

    finally:
        with lock:
            state["busy"] = False
        scan_lock.release()


def scan_loop():
    while True:
        scan_event.wait(SCAN_INTERVAL)
        scan_event.clear()
        perform_scan()


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({"ok": True, "service": "QX QUANT"})


@app.route("/api/state")
def api_state():
    with lock:
        response = dict(state)
        response["pairs"] = dict(state["pairs"])
        response["history"] = list(history)

    response["connection"] = (
        "CONNECTED" if feed.connected else "DISCONNECTED"
    )
    response["candles"] = store.count()
    response["ticks"] = (
        int(time.time() - feed.last_tick)
        if feed.last_tick else None
    )
    response["timer_remaining"] = 60 - (int(time.time()) % 60)

    return jsonify(response)


@app.route("/api/scan", methods=["POST"])
def api_scan():
    with lock:
        if state["busy"]:
            return jsonify({
                "ok": False,
                "message": "Scan already running"
            }), 409

        state["scan_message"] = "START REQUESTED"

    scan_event.set()

    return jsonify({
        "ok": True,
        "message": "New scan started"
    })


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT 100 AI ULTRA</title>

<style>
* { box-sizing: border-box; }

body {
    margin: 0;
    padding: 12px;
    background: #080d18;
    color: white;
    font-family: Arial, sans-serif;
}

.container {
    max-width: 850px;
    margin: auto;
}

.header {
    text-align: center;
    padding: 18px 5px;
}

.header h1 {
    color: #32d9ff;
    font-size: 26px;
    margin: 0 0 8px;
}

.subtitle {
    color: #a4b3ca;
    font-size: 12px;
}

.statusbar {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 10px;
    margin-bottom: 14px;
}

.statusbox {
    background: #142139;
    border: 1px solid #293c5b;
    border-radius: 12px;
    padding: 13px;
    text-align: center;
    font-size: 12px;
}

.statusbox strong {
    display: block;
    margin-top: 6px;
    color: #36d9ff;
    font-size: 17px;
}

.start-button {
    width: 100%;
    border: 0;
    border-radius: 15px;
    padding: 19px 10px;
    margin: 4px 0 16px;
    background: linear-gradient(110deg, #087a52, #00c982);
    color: white;
    font-size: 22px;
    font-weight: 900;
    cursor: pointer;
    box-shadow: 0 5px 18px #00bd7950;
}

.start-button:disabled {
    opacity: .65;
    cursor: wait;
}

.scan-message {
    text-align: center;
    color: #9fb6d5;
    font-size: 12px;
    margin: -7px 0 14px;
}

.card {
    background: #121d30;
    border: 1px solid #293b59;
    border-radius: 17px;
    padding: 17px;
    margin-bottom: 15px;
    box-shadow: 0 5px 18px #0005;
}

.pairname {
    font-size: 20px;
    font-weight: bold;
    color: #e2edff;
}

.timeframe {
    color: #8da5c5;
    font-size: 12px;
    margin-top: 5px;
}

.signal {
    margin: 15px 0;
    padding: 17px 5px;
    border-radius: 14px;
    text-align: center;
    font-size: 62px;
    font-weight: 1000;
}

.UP {
    background: #063c2c;
    color: #00ff9d;
}

.DOWN {
    background: #471c2a;
    color: #ff536c;
}

.WAIT {
    background: #45391b;
    color: #ffdc65;
}

.grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 10px;
}

.metric {
    background: #1c2b43;
    border-radius: 11px;
    padding: 13px 10px;
    min-width: 0;
}

.metric small {
    display: block;
    color: #9cafca;
    font-size: 11px;
    margin-bottom: 8px;
}

.metric strong {
    font-size: 17px;
    overflow-wrap: anywhere;
}

.reason {
    background: #192840;
    border-radius: 10px;
    padding: 12px;
    margin-top: 12px;
    color: #c0d0e7;
    font-size: 13px;
    line-height: 1.6;
    overflow-wrap: anywhere;
}

.section-title {
    font-weight: bold;
    font-size: 16px;
    margin-bottom: 14px;
}

.engine-text {
    color: #35d9ff;
    line-height: 1.9;
    font-size: 13px;
}

.history-item {
    padding: 10px 3px;
    border-bottom: 1px solid #293b59;
    font-size: 13px;
    display: flex;
    justify-content: space-between;
    gap: 8px;
}

.history-UP { color: #00ff9d; }
.history-DOWN { color: #ff536c; }

.footer {
    color: #8193ae;
    text-align: center;
    font-size: 11px;
    line-height: 1.8;
    padding: 18px 5px;
}

@media(max-width:420px) {
    body { padding: 8px; }
    .header h1 { font-size: 23px; }
    .signal { font-size: 52px; }
}
</style>
</head>

<body>
<div class="container">

    <div class="header">
        <h1>QX QUANT 100 AI ULTRA</h1>
        <div class="subtitle">
            30 SCANNER + 70 CONFIRMATION | OTC M1
        </div>
    </div>

    <div class="statusbar">
        <div class="statusbox">
            CONNECTION
            <strong id="connection">CONNECTING</strong>
        </div>
        <div class="statusbox">
            M1 TIMER
            <strong id="timer">60s</strong>
        </div>
    </div>

    <button class="start-button" id="startButton"
            onclick="startScan()">
        ⭐ START / GENERATE
    </button>

    <div class="scan-message" id="scanMessage">
        Press START to generate a fresh scan
    </div>

    <div id="cards">
        <div class="card">Waiting for market data...</div>
    </div>

    <div class="card">
        <div class="section-title">ENGINE DIAGNOSTICS</div>
        <div class="engine-text">
            Scanner System: 30 checks<br>
            Confirmation System: 70 checks<br>
            Total Checks: 100<br>
            Timeframe: M1<br>
            Market: OTC<br>
            Mode: Signal Only
        </div>
        <div class="reason" id="diagnostics">
            Waiting for market feed...
        </div>
    </div>

    <div class="card">
        <div class="section-title">SIGNAL HISTORY</div>
        <div id="history">No confirmed signals yet.</div>
    </div>

    <div class="footer">
        QX QUANT 100 AI ULTRA<br>
        Signal only. No automatic trading.<br>
        Confidence is not a guarantee.
    </div>

</div>

<script>
function safe(value) {
    return String(value ?? "").replace(/[&<>"']/g, c => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    })[c]);
}

async function startScan() {
    const button = document.getElementById("startButton");
    const message = document.getElementById("scanMessage");

    button.disabled = true;
    button.textContent = "⏳ SCANNING...";
    message.textContent = "Requesting fresh market analysis...";

    try {
        const response = await fetch("/api/scan", {
            method: "POST"
        });

        const data = await response.json();

        if (!response.ok) {
            message.textContent = data.message || "Scan already running";
        } else {
            message.textContent = "Scan started. Waiting for results...";
        }

    } catch (error) {
        message.textContent = "Could not start scan. Try again.";
        button.disabled = false;
        button.textContent = "⭐ START / GENERATE";
    }
}

function renderPair(pair, data) {
    let direction = data.direction || "WAIT";

    if (!["UP", "DOWN"].includes(direction)) {
        direction = "WAIT";
    }

    const scanner = data.scanner_votes || {};
    const confirmation = data.confirmation_votes || {};

    return `
    <div class="card">
        <div class="pairname">${safe(pair)}</div>
        <div class="timeframe">OTC MARKET | M1 TIMEFRAME</div>
        <div class="signal ${direction}">${direction}</div>

        <div class="grid">
            <div class="metric">
                <small>CONFIDENCE SCORE</small>
                <strong>${safe(data.confidence)}%</strong>
            </div>
            <div class="metric">
                <small>RSI VALUE</small>
                <strong>${safe(data.rsi)}</strong>
            </div>
            <div class="metric">
                <small>30 SCANNER VOTES</small>
                <strong>${safe(scanner.UP || 0)} UP / ${safe(scanner.DOWN || 0)} DOWN</strong>
            </div>
            <div class="metric">
                <small>70 CONFIRMATION VOTES</small>
                <strong>${safe(confirmation.UP || 0)} UP / ${safe(confirmation.DOWN || 0)} DOWN</strong>
            </div>
        </div>

        <div class="reason">
            STATUS: ${safe(data.status || "WAIT")}<br>
            REASON: ${safe(data.reason || "Waiting")}<br>
            COMPLETED CANDLES: ${safe(data.candles || 0)}
        </div>
    </div>`;
}

async function updateDashboard() {
    try {
        const response = await fetch("/api/state", {
            cache: "no-store"
        });

        if (!response.ok) throw new Error("API error");

        const data = await response.json();

        document.getElementById("connection").textContent =
            data.connection || "DISCONNECTED";

        document.getElementById("timer").textContent =
            (data.timer_remaining ?? 60) + "s";

        const pairs = data.pairs || {};
        let html = "";

        for (const pair of ["USDBDT_otc", "AUDCHF_otc"]) {
            html += renderPair(pair, pairs[pair] || {
                direction: "WAIT",
                confidence: 0,
                rsi: 50,
                candles: 0,
                reason: "Waiting for live candle data"
            });
        }

        document.getElementById("cards").innerHTML = html;

        document.getElementById("diagnostics").textContent =
            "Scans: " + (data.scan_count || 0) +
            " | Stored candles: " + (data.candles || 0) +
            (data.error ? " | Error: " + data.error : "");

        const records = data.history || [];

        document.getElementById("history").innerHTML =
            records.length
            ? records.slice(0, 15).map(item => `
                <div class="history-item">
                    <span>${safe(item.pair)}</span>
                    <b class="history-${safe(item.direction)}">
                        ${safe(item.direction)}
                    </b>
                    <span>${safe(item.confidence)}%</span>
                </div>
            `).join("")
            : "No confirmed signals yet.";

        const button = document.getElementById("startButton");

        if (data.busy) {
            button.disabled = true;
            button.textContent = "⏳ SCANNING...";
        } else {
            button.disabled = false;
            button.textContent = "⭐ START / GENERATE";

            if (data.scan_message === "SCAN COMPLETE") {
                document.getElementById("scanMessage").textContent =
                    "Latest scan completed.";
            }
        }

    } catch (error) {
        document.getElementById("connection").textContent = "API ERROR";
    }
}

updateDashboard();
setInterval(updateDashboard, 2000);
</script>

</body>
</html>
"""


def start_services():
    feed.start()

    worker = threading.Thread(
        target=scan_loop,
        daemon=True
    )
    worker.start()

    # Run an initial scan shortly after startup.
    scan_event.set()


if __name__ == "__main__":
    start_services()

    print("QX QUANT DASHBOARD STARTED", flush=True)

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
    )