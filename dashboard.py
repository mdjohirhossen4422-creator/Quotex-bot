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


logging.basicConfig(level=logging.INFO)

log = logging.getLogger("QXDashboard")

app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))

store = CandleStore()

feed = MultiFeed(
    assets=TARGET_PAIRS,
    periods=[60],
    verbose=True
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
    "auto_candle": True,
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
        "signal": "WAIT",
        "confidence": 0,
        "candles": 0,
        "scanner_votes": 0,
        "confirmation_votes": 0,
        "rsi": 50,
        "reasons": ["Waiting for candle data"]
    }


def perform_scan():

    if not scan_lock.acquire(blocking=False):
        return

    try:

        with lock:

            state["busy"] = True
            state["message"] = "SCANNING MARKET"

        results = {}

        for pair in TARGET_PAIRS:

            candles = store.get_candles(
                pair,
                60,
                300,
                completed_only=True
            )

            if len(candles) < 8:

                results[pair] = {
                    "signal": "WAIT",
                    "confidence": 0,
                    "candles": len(candles),
                    "scanner_votes": 0,
                    "confirmation_votes": 0,
                    "scanner_up": 0,
                    "scanner_down": 0,
                    "confirmation_up": 0,
                    "confirmation_down": 0,
                    "rsi": 50,
                    "reasons": [
                        "Need 8 completed candles; have "
                        + str(len(candles))
                    ]
                }

            else:

                results[pair] = analyze_pair(
                    pair,
                    store
                )

        with lock:

            state["pairs"].update(results)

            state["last_scan"] = int(time.time())

            state["history"].appendleft({
                "time": time.strftime("%H:%M:%S"),
                "results": {
                    pair: {
                        "signal": data["signal"],
                        "confidence": data["confidence"]
                    }
                    for pair, data in results.items()
                }
            })

            state["message"] = "SCAN COMPLETE"

    except Exception as error:

        with lock:

            state["message"] = (
                "SCAN ERROR: " + str(error)
            )

        log.exception("SCAN ERROR")

    finally:

        with lock:
            state["busy"] = False

        scan_lock.release()


def scan_worker():

    while True:

        scan_event.wait(timeout=30)

        scan_event.clear()

        perform_scan()


def connection_worker():

    while True:

        with lock:

            state["connection"] = (
                "CONNECTED"
                if feed.connected
                else "CONNECTING"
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
        result["pairs"] = dict(state["pairs"])

    result["connection"] = (
        "CONNECTED"
        if feed.connected
        else "CONNECTING"
    )

    result["database_candles"] = store.count()
    result["ticks"] = store.total_ticks()

    result["candle_status"] = {
        pair: {
            "completed": len(
                store.get_candles(pair, 60, 300)
            ),
            "current": None,
            "count": len(
                store.get_candles(pair, 60, 300)
            )
        }
        for pair in TARGET_PAIRS
    }

    result["chart_data"] = {
        pair: store.get_candles(
            pair, 60, 24,
            completed_only=False
        )
        for pair in TARGET_PAIRS
    }

    result["feed_diagnostics"] = feed.status()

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

<meta name="viewport"
content="width=device-width, initial-scale=1">

<title>QX QUANT 100 AI ULTRA</title>

<style>

* {
    box-sizing: border-box;
}

body {
    margin: 0;
    background: #08111f;
    color: #edf4ff;
    font-family: Arial, sans-serif;
}

.wrap {
    max-width: 850px;
    margin: auto;
    padding: 16px;
}

.top {
    padding: 18px;
    border: 1px solid #26364d;
    border-radius: 16px;
    background: #101d30;
}

h1 {
    font-size: 23px;
    margin: 0 0 8px;
}

.muted {
    color: #9eb0c9;
    font-size: 13px;
}

.pill {
    display: inline-block;
    padding: 6px 10px;
    border-radius: 20px;
    background: #26364d;
    margin: 5px 4px 0 0;
    font-size: 12px;
}

.grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 12px;
    margin-top: 14px;
}

.card {
    background: #101d30;
    border: 1px solid #26364d;
    border-radius: 16px;
    padding: 16px;
}

.pair {
    font-size: 15px;
    color: #a9bbd3;
}

.signal {
    font-size: 40px;
    font-weight: 900;
    margin: 14px 0;
}

.UP {
    color: #39e28d;
}

.DOWN {
    color: #ff6579;
}

.WAIT {
    color: #ffd166;
}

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

.small {
    font-size: 13px;
    color: #a9bbd3;
    line-height: 1.7;
}

@media(max-width:520px) {

    .grid {
        grid-template-columns: 1fr;
    }

    .signal {
        font-size: 44px;
    }

}

</style>

</head>

<body>

<div class="wrap">

<div class="top">

<h1>QX QUANT 100 AI ULTRA</h1>

<div class="muted">
M1 OTC • 30 SCANNER + 70 CONFIRMATION
</div>

<span class="pill" id="conn">
CONNECTING
</span>

<span class="pill">
AUTO CANDLE ON
</span>

<span class="pill">
SIGNAL ONLY
</span>

<button onclick="scanNow()">
⭐ START / GENERATE
</button>

<div class="small" id="msg">
Starting feed...
</div>

</div>

<div class="grid" id="pairs"></div>

<div class="card" style="margin-top:12px">

<b>FEED DIAGNOSTICS</b>

<div class="small" id="diag">
Loading...
</div>

</div>

<div class="small" style="padding:14px">

Signals are technical estimates, not guarantees.
OTCFeed Free data may be delayed by 15 minutes.

</div>

</div>

<script>

async function refresh() {

    try {

        const response = await fetch("/api/state");

        const s = await response.json();

        document.getElementById("conn").textContent =
            s.connection;

        document.getElementById("msg").textContent =
            s.message +
            " • Candles: " +
            s.database_candles;

        const root = document.getElementById("pairs");

        root.innerHTML = "";

        Object.keys(s.pairs).forEach(pair => {

            const d = s.pairs[pair];

            const el = document.createElement("div");

            el.className = "card";

            el.innerHTML = `
                <div class="pair">${pair}</div>

                <div class="signal ${d.signal}">
                    ${d.signal}
                </div>

                <div class="small">
                    Confidence: ${d.confidence}%<br>
                    Candles: ${d.candles}<br>
                    Scanner UP/DOWN:
                    ${d.scanner_up || 0}/
                    ${d.scanner_down || 0}<br>
                    Confirmation UP/DOWN:
                    ${d.confirmation_up || 0}/
                    ${d.confirmation_down || 0}<br>
                    RSI: ${d.rsi ?? 50}
                </div>

                <hr style="border-color:#26364d">

                <div class="small">
                    ${(d.reasons || []).join("<br>")}
                </div>
            `;

            root.appendChild(el);

        });

        const f = s.feed_diagnostics || {};

        document.getElementById("diag").textContent =
            "Provider: " + (f.provider || "—") +
            " | Poll: " + (f.poll_seconds || "—") +
            " sec | Error: " + (f.last_error || "None");

    }

    catch(error) {

        document.getElementById("msg").textContent =
            "Dashboard error: " + error;

    }

}


async function scanNow() {

    document.getElementById("msg").textContent =
        "Scan requested...";

    await fetch("/api/scan", {
        method: "POST"
    });

    refresh();

}


refresh();

setInterval(refresh, 5000);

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

    scan_event.set()


start_services()


if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )