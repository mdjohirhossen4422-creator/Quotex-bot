#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - 100 CHECK M1 OTC SIGNAL DASHBOARD
30 Scanner + 70 Confirmation
Signal only. No auto trading.
"""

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
}

history = deque(maxlen=100)


def scan_loop():
    while True:
        try:
            with lock:
                state["busy"] = True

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

                if result["direction"] in ("UP", "DOWN"):
                    history.appendleft({
                        "pair": pair,
                        "direction": result["direction"],
                        "confidence": result["confidence"],
                        "time": int(time.time()),
                    })

            with lock:
                state["pairs"] = results
                state["connection"] = (
                    "CONNECTED" if feed.connected else "DISCONNECTED"
                )
                state["last_scan"] = int(time.time())
                state["scan_count"] += 1
                state["error"] = feed.error

        except Exception as exc:
            traceback.print_exc()

            with lock:
                state["error"] = str(exc)

        finally:
            with lock:
                state["busy"] = False

        time.sleep(SCAN_INTERVAL)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "QX QUANT",
    })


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


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT 100 AI ULTRA</title>

<style>
* {
    box-sizing: border-box;
}

body {
    margin: 0;
    padding: 14px;
    background: #080d18;
    color: #ffffff;
    font-family: Arial, sans-serif;
}

.container {
    max-width: 900px;
    margin: auto;
}

.header {
    text-align: center;
    padding: 18px 8px;
}

.header h1 {
    color: #36d9ff;
    font-size: 27px;
    margin: 0 0 8px;
}

.subtitle {
    color: #9baac2;
    font-size: 12px;
}

.status {
    display: flex;
    justify-content: space-between;
    gap: 10px;
    background: #131d30;
    border: 1px solid #273854;
    padding: 13px;
    border-radius: 12px;
    margin-bottom: 14px;
    font-size: 13px;
}

.card {
    background: #121c2e;
    border: 1px solid #293a56;
    border-radius: 17px;
    padding: 17px;
    margin-bottom: 16px;
}

.pair {
    font-size: 19px;
    color: #dce9ff;
    font-weight: bold;
}

.signal {
    text-align: center;
    font-size: 58px;
    font-weight: 900;
    padding: 15px 5px;
    margin: 12px 0;
    border-radius: 14px;
    background: #263248;
    letter-spacing: 2px;
}

.UP {
    color: #00f59b;
    background: #063b2c;
}

.DOWN {
    color: #ff5268;
    background: #481c2b;
}

.WAIT {
    color: #ffd45c;
    background: #423719;
}

.metrics {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 10px;
}

.metric {
    background: #1b2940;
    padding: 13px;
    border-radius: 11px;
}

.metric small {
    color: #9aacc8;
    display: block;
    margin-bottom: 7px;
}

.metric strong {
    font-size: 19px;
}

.reason {
    color: #aab9d0;
    font-size: 13px;
    line-height: 1.5;
    margin-top: 13px;
}

.engine {
    color: #38d7ff;
    font-size: 13px;
    margin-top: 14px;
}

.footer {
    color: #8292ac;
    font-size: 11px;
    text-align: center;
    line-height: 1.7;
    padding: 15px 5px;
}

#history {
    font-size: 12px;
    line-height: 1.9;
    color: #cbd8ed;
}

@media (max-width: 420px) {
    body {
        padding: 9px;
    }

    .signal {
        font-size: 48px;
    }

    .header h1 {
        font-size: 23px;
    }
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

    <div class="status">
        <span>Feed: <b id="connection">CONNECTING</b></span>
        <span>M1: <b id="timer">60s</b></span>
    </div>

    <div id="cards">
        <div class="card">Loading market data...</div>
    </div>

    <div class="card">
        <b>ENGINE DIAGNOSTICS</b>
        <div class="engine">
            Scanner: 30 checks<br>
            Confirmation: 70 checks<br>
            Timeframe: M1<br>
            Mode: Signal only
        </div>
        <div class="reason" id="diagnostics">
            Waiting for market feed...
        </div>
    </div>

    <div class="card">
        <b>RECENT SIGNAL HISTORY</b>
        <div id="history">No confirmed signals yet.</div>
    </div>

    <div class="footer">
        QX QUANT | Technical signal dashboard<br>
        No automatic trading. Confidence is not a guarantee.
    </div>

</div>

<script>
function escapeHTML(value) {
    return String(value ?? "").replace(/[&<>"']/g, function(c) {
        return {
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;"
        }[c];
    });
}

function renderPair(pair, data) {
    const direction = ["UP", "DOWN"].includes(data.direction)
        ? data.direction : "WAIT";

    const scanner = data.scanner_votes || {};
    const confirmation = data.confirmation_votes || {};

    return `
    <div class="card">
        <div class="pair">${escapeHTML(pair)}</div>

        <div class="signal ${direction}">
            ${direction}
        </div>

        <div class="metrics">
            <div class="metric">
                <small>CONFIDENCE SCORE</small>
                <strong>${escapeHTML(data.confidence)}%</strong>
            </div>

            <div class="metric">
                <small>RSI</small>
                <strong>${escapeHTML(data.rsi)}</strong>
            </div>

            <div class="metric">
                <small>30 SCANNER</small>
                <strong>
                    ${escapeHTML(scanner.UP || 0)} UP /
                    ${escapeHTML(scanner.DOWN || 0)} DOWN
                </strong>
            </div>

            <div class="metric">
                <small>70 CONFIRMATION</small>
                <strong>
                    ${escapeHTML(confirmation.UP || 0)} UP /
                    ${escapeHTML(confirmation.DOWN || 0)} DOWN
                </strong>
            </div>
        </div>

        <div class="reason">
            ${escapeHTML(data.reason)}
            <br>
            Completed candles: ${escapeHTML(data.candles)}
        </div>
    </div>`;
}

async function updateDashboard() {
    try {
        const response = await fetch("/api/state", {
            cache: "no-store"
        });

        const data = await response.json();

        document.getElementById("connection").textContent =
            data.connection || "DISCONNECTED";

        document.getElementById("timer").textContent =
            (data.timer_remaining ?? 60) + "s";

        const pairs = data.pairs || {};
        let html = "";

        for (const pair of ["USDBDT_otc", "AUDCHF_otc"]) {
            html += renderPair(
                pair,
                pairs[pair] || {
                    direction: "WAIT",
                    confidence: 0,
                    rsi: 50,
                    candles: 0,
                    reason: "Waiting for data"
                }
            );
        }

        document.getElementById("cards").innerHTML = html;

        document.getElementById("diagnostics").textContent =
            "Scans: " + data.scan_count +
            " | Stored candles: " + data.candles +
            " | Last scan: " +
            (data.last_scan
                ? new Date(data.last_scan * 1000).toLocaleTimeString()
                : "Waiting") +
            (data.error ? " | Error: " + data.error : "");

        const records = data.history || [];

        document.getElementById("history").innerHTML =
            records.length
            ? records.slice(0, 12).map(item =>
                `<div>${escapeHTML(item.pair)} —
                <b>${escapeHTML(item.direction)}</b> —
                ${escapeHTML(item.confidence)}%</div>`
              ).join("")
            : "No confirmed signals yet.";

    } catch (error) {
        document.getElementById("connection").textContent =
            "API ERROR";
    }
}

updateDashboard();
setInterval(updateDashboard, 3000);
</script>

</body>
</html>
"""


def start_services():
    feed.start()

    thread = threading.Thread(
        target=scan_loop,
        daemon=True
    )
    thread.start()


if __name__ == "__main__":
    start_services()

    print(
        "QX QUANT SIGNAL DASHBOARD STARTED",
        flush=True
    )

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
    )