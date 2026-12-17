#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA
QX QUANT — 30 SCANNER + 70 CONFIRMATION
OTC M1 SIGNAL DASHBOARD

Signal only. No auto trading.
"""

from __future__ import annotations

import json
import os
import threading
import time
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import candle_store
import scan as scanner


HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = max(3, int(os.getenv("SCAN_INTERVAL", "5")))
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

ENGINE_NAME = "30+70 ADAPTIVE CONSENSUS"

state_lock = threading.RLock()
scan_lock = threading.Lock()

feed = None
store = None

scanner_enabled = True

history = deque(maxlen=150)

state = {
    "running": True,
    "busy": False,
    "connection": "STARTING",
    "timeframe": "M1",
    "engine": ENGINE_NAME,
    "sensor_count": 100,
    "scanner_count": 30,
    "confirmation_count": 70,
    "pairs": 0,
    "assets": [],
    "ticks": 0,
    "candles": 0,
    "signals": [],
    "previews": [],
    "results": [],
    "signal_count": 0,
    "preview_count": 0,
    "ready": 0,
    "waiting": 0,
    "last_scan": 0,
    "scan_meta": {},
    "error": "",
    "message": "Starting dashboard..."
}


def safe_int(value, default=0):
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return default


def safe_float(value, default=0):
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return default


def direction_of(value):
    value = str(value or "").strip().upper()

    if value in ("UP", "DOWN"):
        return value

    return ""


def get_feed_status():
    if feed is None:
        return {}

    try:
        result = feed.status()

        if isinstance(result, dict):
            return result

    except Exception as exc:
        return {
            "connection": "ERROR",
            "error": str(exc)
        }

    return {}


def update_feed_state():
    info = get_feed_status()

    connection = str(
        info.get("connection", "")
    ).upper()

    connected = info.get(
        "connected",
        connection == "CONNECTED"
    )

    assets = info.get("assets") or []

    if not isinstance(assets, list):
        assets = []

    with state_lock:

        if connected is True or str(connected).upper() in (
            "TRUE", "1", "CONNECTED"
        ):
            state["connection"] = "CONNECTED"

        elif connection in (
            "CONNECTING",
            "RECONNECTING",
            "STARTING",
            "ERROR"
        ):
            state["connection"] = connection

        else:
            state["connection"] = "DISCONNECTED"

        if assets:
            state["assets"] = list(assets)
            state["pairs"] = len(assets)

        state["ticks"] = safe_int(
            info.get(
                "database_ticks",
                info.get("ticks", 0)
            )
        )

        state["candles"] = safe_int(
            info.get(
                "database_candles",
                info.get("candles", 0)
            )
        )

        if info.get("error"):
            state["error"] = str(info["error"])


def normalize_result(item):

    if not isinstance(item, dict):
        return None

    result = dict(item)

    direction = (
        direction_of(item.get("signal"))
        or direction_of(item.get("direction"))
        or direction_of(item.get("type"))
        or direction_of(item.get("action"))
    )

    result["pair"] = (
        item.get("pair")
        or item.get("asset")
        or item.get("symbol")
        or "UNKNOWN"
    )

    result["direction"] = direction or "WAIT"

    result["confidence"] = safe_float(
        item.get("confidence", item.get("score", 0))
    )

    result["agreement"] = safe_float(
        item.get("agreement", item.get("consensus", 0))
    )

    result["status"] = str(
        item.get("status", "WAIT")
    ).upper()

    result["candles"] = safe_int(
        item.get("candles", 0)
    )

    return result


# --------------------------------------------------
# MARKETQX FEED
# --------------------------------------------------

def start_feed():

    global feed, store

    os.makedirs(
        os.path.dirname(DB_PATH) or ".",
        exist_ok=True
    )

    while True:

        try:

            with state_lock:
                state["connection"] = "STARTING"
                state["error"] = ""

            store = candle_store.CandleStore(
                path=DB_PATH
            )

            feed = candle_store.MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=store,
                wait_instruments=75,
                verbose=True,
                retry_seconds=12
            )

            print(
                "MARKETQX MULTIFEED STARTED",
                flush=True
            )

            while True:
                update_feed_state()
                time.sleep(3)

        except Exception as exc:

            print(
                "FEED ERROR:",
                traceback.format_exc(),
                flush=True
            )

            with state_lock:
                state["connection"] = "ERROR"
                state["error"] = str(exc)

            time.sleep(12)


# --------------------------------------------------
# SCANNER
# --------------------------------------------------

def run_scan():

    if not scan_lock.acquire(blocking=False):
        return False

    try:

        with state_lock:
            state["busy"] = True
            state["error"] = ""

        update_feed_state()

        current_feed = feed

        if current_feed is None:

            with state_lock:
                state["error"] = (
                    "Feed is not initialized yet"
                )

            return False

        info = get_feed_status()

        assets = info.get("assets") or []

        if not assets:

            with state_lock:

                state["error"] = (
                    "No OTC pairs available. "
                    "MarketQX is reconnecting."
                )

                state["results"] = []
                state["signals"] = []
                state["previews"] = []

                state["signal_count"] = 0
                state["preview_count"] = 0

            return False

        report = scanner.scan_all(
            assets=assets,
            feed=current_feed,
            engine="hybrid",
            top=300,
            include_neutral=True,
            period=PERIOD
        )

        raw = (
            report.get("results", [])
            if isinstance(report, dict)
            else report
        )

        results = []
        signals = []
        previews = []

        for item in raw if isinstance(raw, list) else []:

            result = normalize_result(item)

            if result is None:
                continue

            results.append(result)

            if (
                result["direction"] in ("UP", "DOWN")
                and result["status"] == "CONFIRMED"
            ):
                signals.append(result)

            elif (
                result["direction"] in ("UP", "DOWN")
                and result["status"] == "PREVIEW"
            ):
                previews.append(result)

        meta = (
            report.get("scan_meta", {})
            if isinstance(report, dict)
            else {}
        )

        with state_lock:

            state.update({

                "results": results,
                "signals": signals,
                "previews": previews,

                "signal_count": len(signals),
                "preview_count": len(previews),

                "ready": safe_int(
                    meta.get("ready", report.get("ready", 0))
                ),

                "waiting": safe_int(
                    meta.get("waiting", report.get("waiting", 0))
                ),

                "scan_meta": (
                    meta if isinstance(meta, dict) else {}
                ),

                "last_scan": time.time(),

                "message": "Scan completed"
            })

            for item in signals:

                history.appendleft({

                    "time": time.strftime("%H:%M:%S"),

                    "pair": item["pair"],

                    "direction": item["direction"],

                    "confidence": item["confidence"],

                    "agreement": item["agreement"]

                })

        print(
            "SCAN COMPLETE:",
            len(assets),
            "pairs | CONFIRMED:",
            len(signals),
            "| PREVIEW:",
            len(previews),
            flush=True
        )

        return True

    except Exception as exc:

        print(
            "SCAN ERROR:",
            traceback.format_exc(),
            flush=True
        )

        with state_lock:
            state["error"] = str(exc)

        return False

    finally:

        with state_lock:
            state["busy"] = False

        scan_lock.release()


def scanner_worker():

    global scanner_enabled

    while True:

        try:

            if scanner_enabled and feed is not None:
                run_scan()

        except Exception:

            print(
                "SCANNER WORKER ERROR:",
                traceback.format_exc(),
                flush=True
            )

        time.sleep(SCAN_INTERVAL)


def get_state():

    update_feed_state()

    with state_lock:

        result = dict(state)

        for key in (
            "assets",
            "results",
            "signals",
            "previews"
        ):
            result[key] = list(state[key])

        result["scan_meta"] = dict(
            state["scan_meta"]
        )

        result["history"] = list(history)

        result["running"] = scanner_enabled

        return result


# --------------------------------------------------
# MOBILE DASHBOARD
# --------------------------------------------------

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>

<meta charset="UTF-8">

<meta name="viewport"
content="width=device-width,initial-scale=1,maximum-scale=1">

<meta name="theme-color" content="#080d18">

<title>QUOTEX 100 AI ULTRA</title>

<style>

* {
    box-sizing: border-box;
}

body {
    margin: 0;
    background: #080d18;
    color: #f1f5f9;
    font-family: Arial, sans-serif;
}

header {
    text-align: center;
    padding: 19px 10px;
    background: #101a2c;
    border-bottom: 1px solid #26354c;
}

h1 {
    color: #38bdf8;
    font-size: 23px;
    margin: 0;
    font-weight: 900;
}

.subtitle {
    color: #94a3b8;
    font-size: 12px;
    margin-top: 8px;
}

.container {
    max-width: 850px;
    margin: auto;
    padding: 12px;
}

.grid {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 9px;
}

.card {
    background: #111c2e;
    border: 1px solid #26354c;
    border-radius: 13px;
    padding: 13px;
    min-width: 0;
}

.label {
    font-size: 10px;
    color: #94a3b8;
}

.value {
    font-size: 21px;
    font-weight: bold;
    margin-top: 7px;
    overflow-wrap: anywhere;
}

.signal {
    margin-top: 15px;
    min-height: 280px;
    border-radius: 20px;
    background: #101a2c;
    border: 2px solid #334155;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    padding: 20px 10px;
    text-align: center;
    transition: border-color .2s;
}

.signal.up-border {
    border-color: #22c55e;
}

.signal.down-border {
    border-color: #fb7185;
}

.signal.wait-border {
    border-color: #eab308;
}

.signal-title {
    font-size: 13px;
    color: #94a3b8;
    font-weight: bold;
}

.signal-value {
    font-size: 100px;
    font-weight: 900;
    line-height: 1.1;
    margin: 18px 0;
    overflow-wrap: anywhere;
}

.up {
    color: #22c55e;
}

.down {
    color: #fb7185;
}

.wait {
    color: #facc15;
}

.preview {
    color: #38bdf8;
}

.pair-name {
    font-size: 19px;
    font-weight: bold;
}

.small {
    font-size: 12px;
    color: #94a3b8;
    margin-top: 7px;
}

button {
    width: 100%;
    border: 0;
    border-radius: 13px;
    padding: 17px 10px;
    margin-top: 11px;
    color: white;
    font-size: 17px;
    font-weight: 900;
    cursor: pointer;
}

button:disabled {
    opacity: .55;
}

.start {
    background: #0284c7;
}

.scan {
    background: #2563eb;
}

.stop {
    background: #be123c;
}

.section {
    margin-top: 13px;
}

h3 {
    font-size: 14px;
    color: #38bdf8;
    margin: 0 0 11px;
}

.table-wrap {
    overflow-x: auto;
}

table {
    width: 100%;
    min-width: 360px;
    border-collapse: collapse;
    font-size: 12px;
}

td, th {
    text-align: left;
    padding: 10px 6px;
    border-bottom: 1px solid #26354c;
    white-space: nowrap;
}

th {
    color: #94a3b8;
}

.error {
    color: #fb7185;
    font-size: 12px;
    margin-top: 10px;
    line-height: 1.5;
    overflow-wrap: anywhere;
}

.notice {
    background: #172338;
    padding: 13px;
    border-radius: 11px;
    margin-top: 14px;
    font-size: 11px;
    color: #cbd5e1;
    line-height: 1.7;
    text-align: center;
}

.statusline {
    display: flex;
    justify-content: space-between;
    gap: 8px;
    flex-wrap: wrap;
}

@media(max-width:400px) {

    h1 {
        font-size: 20px;
    }

    .signal-value {
        font-size: 78px;
    }

    .signal {
        min-height: 245px;
    }

    .value {
        font-size: 18px;
    }
}

</style>
</head>

<body>

<header>

<h1>QUOTEX 100 AI ULTRA</h1>

<div class="subtitle">
QX QUANT • 30 SCANNER + 70 CONFIRMATION • OTC M1
</div>

</header>

<main class="container">

<div class="grid">

<div class="card">
<div class="label">CONNECTION</div>
<div class="value" id="connection">STARTING</div>
</div>

<div class="card">
<div class="label">OTC PAIRS</div>
<div class="value" id="pairs">0</div>
</div>

<div class="card">
<div class="label">LIVE TICKS</div>
<div class="value" id="ticks">0</div>
</div>

<div class="card">
<div class="label">SAVED CANDLES</div>
<div class="value" id="candles">0</div>
</div>

<div class="card">
<div class="label">SCANNER SENSORS</div>
<div class="value">30</div>
</div>

<div class="card">
<div class="label">CONFIRMATION VOTES</div>
<div class="value">70</div>
</div>

</div>


<!-- LARGE SIGNAL DISPLAY -->

<section class="signal wait-border" id="signalBox">

<div class="signal-title" id="signalTitle">
LATEST OTC M1 SIGNAL
</div>

<div class="signal-value wait" id="signal">
WAIT
</div>

<div class="pair-name" id="pair">
Waiting for market data
</div>

<div class="small" id="signalStatus">
No directional signal yet
</div>

<div class="small" id="confidence">
Confidence: --
</div>

<div class="small" id="agreement">
Agreement: --
</div>

<div class="small" id="scanTime">
Last scan: --
</div>

</section>


<button class="start" id="startButton"
onclick="startScan()">

⭐ START / GENERATE

</button>

<button class="scan" id="scanButton"
onclick="scanNow()">

⚡ SCAN NOW

</button>

<button class="stop" id="stopButton"
onclick="stopScanner()">

■ STOP SCANNER

</button>


<div class="small statusline">

<span id="buttonStatus">
Automatic scanner active
</span>

<span id="readyStatus">
Ready: 0
</span>

</div>

<div class="error" id="error"></div>


<section class="section card">

<h3>LIVE SIGNAL RESULTS</h3>

<div class="table-wrap">

<table>

<thead>
<tr>
<th>PAIR</th>
<th>DIRECTION</th>
<th>STATUS</th>
<th>SCORE</th>
<th>CANDLES</th>
</tr>
</thead>

<tbody id="results">

<tr>
<td colspan="5">Waiting for market data...</td>
</tr>

</tbody>

</table>

</div>

</section>


<section class="section card">

<h3>CONFIRMED SIGNAL HISTORY</h3>

<div class="table-wrap">

<table>

<thead>
<tr>
<th>TIME</th>
<th>PAIR</th>
<th>DIRECTION</th>
<th>SCORE</th>
</tr>
</thead>

<tbody id="history">

<tr>
<td colspan="4">No confirmed signals yet</td>
</tr>

</tbody>

</table>

</div>

</section>


<div class="notice">

QX QUANT • OTC M1

<br>

30 SCANNER + 70 CONFIRMATION VOTES

<br>

PREVIEW = PRELIMINARY TECHNICAL INDICATION

<br>

CONFIRMED = REQUIRES AT LEAST 8 GENUINE CLOSED M1 CANDLES

<br>

SIGNAL ONLY • NO AUTO TRADING

<br>

Signals can be wrong. Confidence is not a guarantee.

</div>

</main>


<script>

let busy = false;

function esc(value) {

    return String(value ?? "").replace(
        /[&<>"']/g,
        c => ({
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;"
        }[c])
    );

}


function pct(value) {

    let n = Number(value || 0);

    if (n <= 1) n *= 100;

    return n.toFixed(1) + "%";

}


function renderRows(items) {

    if (!items.length) {
        return '<tr><td colspan="5">No pair data yet</td></tr>';
    }

    return items.slice(0, 62).map(x => {

        let direction = x.direction || "WAIT";

        let cls = direction === "UP"
            ? "up"
            : direction === "DOWN"
            ? "down"
            : "wait";

        return `
        <tr>

        <td>${esc(x.pair)}</td>

        <td class="${cls}">
        ${esc(direction)}
        </td>

        <td>${esc(x.status || "WAIT")}</td>

        <td>${pct(x.confidence)}</td>

        <td>${esc(x.candles ?? "--")}</td>

        </tr>
        `;

    }).join("");

}


function renderHistory(items) {

    if (!items.length) {
        return '<tr><td colspan="4">No confirmed signals yet</td></tr>';
    }

    return items.slice(0, 30).map(x => {

        let cls = x.direction === "UP"
            ? "up"
            : "down";

        return `
        <tr>
        <td>${esc(x.time)}</td>
        <td>${esc(x.pair)}</td>
        <td class="${cls}">${esc(x.direction)}</td>
        <td>${pct(x.confidence)}</td>
        </tr>
        `;

    }).join("");

}


function showSignal(item) {

    const box = document.getElementById("signalBox");

    const signal = document.getElementById("signal");

    if (!item) {

        signal.textContent = "WAIT";

        signal.className = "signal-value wait";

        box.className = "signal wait-border";

        document.getElementById("signalTitle").textContent =
            "NO CLEAR DIRECTION";

        document.getElementById("pair").textContent =
            "Waiting for genuine candle data";

        document.getElementById("signalStatus").textContent =
            "No valid UP or DOWN result";

        document.getElementById("confidence").textContent =
            "Confidence: --";

        document.getElementById("agreement").textContent =
            "Agreement: --";

        return;
    }

    const direction = item.direction;

    const isPreview = item.status === "PREVIEW";

    if (direction === "UP") {

        signal.textContent = "↑ UP";

        signal.className = "signal-value up";

        box.className = "signal up-border";

    } else if (direction === "DOWN") {

        signal.textContent = "↓ DOWN";

        signal.className = "signal-value down";

        box.className = "signal down-border";

    } else {

        showSignal(null);

        return;

    }

    document.getElementById("signalTitle").textContent =
        isPreview
        ? "PREVIEW SIGNAL — NOT CONFIRMED"
        : "CONFIRMED OTC M1 SIGNAL";

    document.getElementById("pair").textContent =
        item.pair || "Unknown pair";

    document.getElementById("signalStatus").textContent =
        isPreview
        ? "Preliminary technical indication"
        : "Confirmation filter passed";

    document.getElementById("confidence").textContent =
        "Technical score: " + pct(item.confidence);

    document.getElementById("agreement").textContent =
        "Agreement: " + pct(item.agreement);

}


async function refresh() {

    try {

        const response = await fetch(
            "/api/state",
            {cache: "no-store"}
        );

        if (!response.ok) {
            throw Error("HTTP " + response.status);
        }

        const data = await response.json();

        document.getElementById("connection").textContent =
            data.connection || "UNKNOWN";

        document.getElementById("pairs").textContent =
            data.pairs || 0;

        document.getElementById("ticks").textContent =
            data.ticks || 0;

        document.getElementById("candles").textContent =
            data.candles || 0;

        document.getElementById("readyStatus").textContent =
            "Confirmed-ready: " + (data.ready ?? 0)
            + " • Preview: " + (data.preview_count ?? 0)
            + " • Waiting: " + (data.waiting ?? 0);

        const confirmed = data.signals || [];

        const previews = data.previews || [];

        /*
        Prefer confirmed signals.
        If none, show a genuine preview.
        Otherwise show WAIT.
        */

        const latest = confirmed[0] || previews[0] || null;

        showSignal(latest);

        document.getElementById("scanTime").textContent =
            data.last_scan
            ? "Last scan: " +
              new Date(data.last_scan * 1000).toLocaleTimeString()
            : "Last scan: --";

        document.getElementById("results").innerHTML =
            renderRows(data.results || []);

        document.getElementById("history").innerHTML =
            renderHistory(data.history || []);

        document.getElementById("error").textContent =
            data.error || "";

        document.getElementById("buttonStatus").textContent =
            data.busy
            ? "Analyzing market..."
            : data.running
            ? "Scanner active"
            : "Scanner stopped";

    } catch (error) {

        document.getElementById("connection").textContent =
            "OFFLINE";

        document.getElementById("error").textContent =
            "API error: " + error.message;

    }

}


async function postAction(path) {

    const response = await fetch(path, {
        method: "POST",
        cache: "no-store"
    });

    const data = await response.json();

    await refresh();

    return data;

}


async function startScan() {

    if (busy) return;

    busy = true;

    const button = document.getElementById("startButton");

    button.disabled = true;

    button.textContent = "STARTING...";

    try {

        const data = await postAction("/api/start");

        if (!data.ok) {

            document.getElementById("error").textContent =
                data.error || "Start request failed";

        }

    } catch (error) {

        document.getElementById("error").textContent =
            error.message;

    } finally {

        busy = false;

        button.disabled = false;

        button.textContent = "⭐ START / GENERATE";

    }

}


async function scanNow() {

    if (busy) return;

    busy = true;

    const button = document.getElementById("scanButton");

    button.disabled = true;

    button.textContent = "SCANNING...";

    try {

        const data = await postAction("/api/scan");

        if (!data.ok) {

            document.getElementById("error").textContent =
                data.state?.error || "Scan did not complete";

        }

    } catch (error) {

        document.getElementById("error").textContent =
            error.message;

    } finally {

        busy = false;

        button.disabled = false;

        button.textContent = "⚡ SCAN NOW";

    }

}


async function stopScanner() {

    try {

        await postAction("/api/stop");

    } catch (error) {

        document.getElementById("error").textContent =
            error.message;

    }

}


setInterval(refresh, 2000);

refresh();

</script>

</body>
</html>
"""


# --------------------------------------------------
# HTTP SERVER
# --------------------------------------------------

class DashboardHandler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200):

        body = json.dumps(
            data,
            ensure_ascii=False,
            default=str
        ).encode("utf-8")

        self.send_response(status)

        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
        )

        self.send_header(
            "Content-Length",
            str(len(body))
        )

        self.send_header(
            "Cache-Control",
            "no-store"
        )

        self.end_headers()

        self.wfile.write(body)


    def do_GET(self):

        path = urlparse(self.path).path

        if path == "/":

            body = HTML.encode("utf-8")

            self.send_response(200)

            self.send_header(
                "Content-Type",
                "text/html; charset=utf-8"
            )

            self.send_header(
                "Content-Length",
                str(len(body))
            )

            self.send_header(
                "Cache-Control",
                "no-store"
            )

            self.end_headers()

            self.wfile.write(body)

        elif path == "/api/state":

            self.send_json(get_state())

        elif path == "/api/health":

            self.send_json({
                "ok": True,
                "service": ENGINE_NAME,
                "timeframe": "M1"
            })

        elif path == "/api/catalog":

            result = get_state()

            self.send_json({
                "assets": result["assets"],
                "pairs": result["pairs"]
            })

        elif path == "/api/journal":

            self.send_json({
                "history": get_state()["history"]
            })

        else:

            self.send_json({
                "error": "Not found"
            }, 404)


    def do_POST(self):

        global scanner_enabled

        path = urlparse(self.path).path

        if path == "/api/start":

            scanner_enabled = True

            with state_lock:
                state["message"] = "Scanner started"

            ok = run_scan()

            self.send_json({
                "ok": ok,
                "state": get_state()
            })

        elif path == "/api/scan":

            scanner_enabled = True

            ok = run_scan()

            self.send_json({
                "ok": ok,
                "state": get_state()
            })

        elif path == "/api/stop":

            scanner_enabled = False

            with state_lock:
                state["message"] = "Scanner stopped"

            self.send_json({
                "ok": True,
                "message": "Scanner stopped",
                "state": get_state()
            })

        else:

            self.send_json({
                "error": "Not found"
            }, 404)


    def log_message(self, fmt, *args):

        print(
            "HTTP:",
            fmt % args,
            flush=True
        )


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    print("=" * 55, flush=True)

    print(
        "QUOTEX 100 AI ULTRA STARTING",
        flush=True
    )

    print(
        "ENGINE:",
        ENGINE_NAME,
        "| M1 | PORT:",
        PORT,
        flush=True
    )

    print(
        "SIGNAL ONLY — NO AUTO TRADING",
        flush=True
    )

    threading.Thread(
        target=start_feed,
        daemon=True,
        name="MarketQX-Feed"
    ).start()

    threading.Thread(
        target=scanner_worker,
        daemon=True,
        name="Signal-Scanner"
    ).start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        DashboardHandler
    )

    server.daemon_threads = True

    print(
        "DASHBOARD STARTED ON PORT",
        PORT,
        flush=True
    )

    server.serve_forever()


if __name__ == "__main__":
    main()