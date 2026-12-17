#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - USD/BDT OTC M1 SIGNAL DASHBOARD
30 SCANNER + 70 CONFIRMATION

Signal only.
No broker login.
No auto trading.
"""

from __future__ import annotations

import os
import json
import time
import threading
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from candle_store import CandleStore, MultiFeed
from scan import scan_all, analyze_pair


# =========================================================
# CONFIGURATION
# =========================================================

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60

SCAN_INTERVAL = 5
FEED_RETRY = 12
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

ENGINE_NAME = "30 SCANNER + 70 CONFIRMATION"

# Exact instrument names only. No guessed pair mapping.
USD_BDT_NAMES = {
    "USDBDT_OTC",
    "USD/BDT_OTC",
    "USD_BDT_OTC",
    "USDBDT-OTC",
}


# =========================================================
# GLOBALS
# =========================================================

lock = threading.RLock()
stop_event = threading.Event()
scan_event = threading.Event()

store = None
feed = None
worker_thread = None
server = None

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

    "pairs": [],
    "pair_count": 0,

    "ticks": 0,
    "candles": 0,
    "scanned": 0,

    "ready": 0,
    "previews": 0,
    "waiting": 0,

    "signals": [],
    "previews_list": [],

    "latest": None,
    "last_scan": None,
    "last_error": None,

    "message": "Starting feed...",

    "usd_bdt_available": False,
    "usd_bdt_pair": None,
}


# =========================================================
# UTILITIES
# =========================================================

def log(*args):
    print("[QX QUANT]", *args, flush=True)


def safe_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def json_bytes(data):
    return json.dumps(
        data,
        ensure_ascii=False,
        default=str
    ).encode("utf-8")


def find_usd_bdt(assets):
    for asset in assets:
        if str(asset).strip().upper() in USD_BDT_NAMES:
            return asset
    return None


def get_feed_status():
    global feed

    if feed is None:
        return {
            "connection": "CONNECTING",
            "connected": False,
            "assets": [],
            "pair_count": 0,
            "ticks": 0,
            "candles": 0,
            "error": "Feed initialization pending",
        }

    try:
        result = feed.status()
        return result if isinstance(result, dict) else {}
    except Exception:
        return {
            "connection": "ERROR",
            "connected": False,
            "assets": [],
            "error": traceback.format_exc(),
        }


# =========================================================
# FEED INITIALIZATION
# =========================================================

def initialize_feed():
    global store, feed

    with lock:
        state["connection"] = "CONNECTING"
        state["message"] = "Initializing MarketQX..."
        state["last_error"] = None

    try:
        if store is None:
            store = CandleStore(DB_PATH)

        if feed is None:
            # MultiFeed starts its own background thread.
            # Do NOT call feed.run().

            new_feed = MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=store,
                wait_instruments=75,
                verbose=True,
                retry_seconds=FEED_RETRY,
            )

            feed = new_feed

            log("Feed worker created.")

    except Exception:
        error = traceback.format_exc()

        with lock:
            state["connection"] = "ERROR"
            state["last_error"] = error
            state["message"] = "Feed initialization failed."

        log(error)


# =========================================================
# UPDATE FEED STATUS
# =========================================================

def update_feed_state():
    fs = get_feed_status()

    assets = fs.get("assets") or []

    with lock:
        state["connection"] = fs.get(
            "connection", "CONNECTING"
        )

        state["pairs"] = list(assets)
        state["pair_count"] = len(assets)

        state["ticks"] = safe_int(fs.get("ticks"))
        state["candles"] = safe_int(
            fs.get(
                "database_candles",
                fs.get("candles", 0)
            )
        )

        state["usd_bdt_pair"] = find_usd_bdt(assets)
        state["usd_bdt_available"] = bool(
            state["usd_bdt_pair"]
        )

        if fs.get("error"):
            state["last_error"] = fs.get("error")

        if fs.get("connected"):
            state["message"] = (
                "MarketQX connected. Scanner is ready."
            )
        else:
            state["message"] = (
                "Waiting for MarketQX feed connection..."
            )


# =========================================================
# SCAN ENGINE
# =========================================================

def run_scan():
    global feed

    fs = get_feed_status()

    # Do not scan before real feed connection.
    if not fs.get("connected"):
        update_feed_state()

        with lock:
            state["busy"] = False
            state["message"] = (
                "WAIT - MarketQX feed is not connected."
            )

        return False

    assets = fs.get("assets") or []

    if not assets:
        with lock:
            state["busy"] = False
            state["message"] = (
                "WAIT - No OTC instruments discovered."
            )
        return False

    with lock:
        if state["busy"]:
            return False

        state["busy"] = True
        state["message"] = "Scanning OTC M1 market..."

    try:
        report = scan_all(
            assets=assets,
            feed=feed,
            engine="hybrid",
            top=300,
            include_neutral=True,
            period=PERIOD,
        )

        results = report.get("results", [])
        signals = report.get("signals", [])
        previews = report.get("previews", [])
        meta = report.get("scan_meta", {})

        signals = sorted(
            signals,
            key=lambda x: x.get("confidence", 0),
            reverse=True
        )

        previews = sorted(
            previews,
            key=lambda x: x.get("confidence", 0),
            reverse=True
        )

        with lock:
            state["scanned"] = len(results)
            state["ready"] = len(signals)
            state["previews"] = len(previews)

            state["waiting"] = safe_int(
                meta.get("waiting")
            )

            state["signals"] = signals[:100]
            state["previews_list"] = previews[:100]

            state["last_scan"] = time.time()

            # Best result for the main dashboard.
            candidates = signals + previews

            if candidates:
                candidates.sort(
                    key=lambda x: x.get("confidence", 0),
                    reverse=True
                )
                state["latest"] = candidates[0]
            else:
                state["latest"] = None

            # Store history only when a result changes.
            for result in candidates:
                item = {
                    "asset": result.get("asset"),
                    "signal": result.get("signal"),
                    "status": result.get("status"),
                    "confidence": result.get("confidence"),
                    "time": time.time(),
                }

                previous = (
                    history[-1] if history else None
                )

                if not previous or (
                    previous.get("asset") != item["asset"]
                    or previous.get("signal") != item["signal"]
                    or previous.get("status") != item["status"]
                ):
                    history.append(item)

            if signals:
                state["message"] = (
                    str(len(signals))
                    + " confirmed technical signals found."
                )
            elif previews:
                state["message"] = (
                    str(len(previews))
                    + " preliminary previews found."
                )
            else:
                state["message"] = (
                    "No consensus. Waiting for more candle data."
                )

            state["last_error"] = None

        log(
            "SCAN COMPLETE:",
            len(results),
            "pairs;",
            len(signals),
            "confirmed;",
            len(previews),
            "previews"
        )

        return True

    except Exception:
        error = traceback.format_exc()

        with lock:
            state["last_error"] = error
            state["message"] = "Scanner error. Check Render logs."

        log("SCAN ERROR:", error)
        return False

    finally:
        with lock:
            state["busy"] = False


# =========================================================
# BACKGROUND WORKER
# =========================================================

def dashboard_worker():
    initialize_feed()

    while not stop_event.is_set():
        try:
            update_feed_state()

            fs = get_feed_status()

            if fs.get("connected"):
                forced = scan_event.is_set()

                if forced:
                    scan_event.clear()
                    run_scan()

                else:
                    last_scan = state.get("last_scan")

                    if (
                        last_scan is None
                        or time.time() - last_scan >= SCAN_INTERVAL
                    ):
                        run_scan()

            else:
                with lock:
                    state["busy"] = False

                    if state["connection"] not in (
                        "ERROR",
                        "STOPPED"
                    ):
                        state["message"] = (
                            "Feed connecting/reconnecting. "
                            "Scanner will start automatically."
                        )

        except Exception:
            error = traceback.format_exc()

            with lock:
                state["last_error"] = error
                state["busy"] = False

            log("WORKER ERROR:", error)

        stop_event.wait(1)


# =========================================================
# API DATA
# =========================================================

def get_state():
    update_feed_state()

    with lock:
        result = dict(state)
        result["history"] = list(history)
        result["signals"] = list(state["signals"])
        result["previews_list"] = list(
            state["previews_list"]
        )
        return result


def get_health():
    result = get_state()

    return {
        "running": result["running"],
        "connection": result["connection"],
        "timeframe": result["timeframe"],
        "engine": result["engine"],
        "pairs": result["pairs"],
        "pair_count": result["pair_count"],
        "ticks": result["ticks"],
        "candles": result["candles"],
        "scanned": result["scanned"],
        "ready": result["ready"],
        "previews": result["previews"],
        "waiting": result["waiting"],
        "usd_bdt_available": result["usd_bdt_available"],
        "usd_bdt_pair": result["usd_bdt_pair"],
        "last_error": result["last_error"],
        "message": result["message"],
    }


# =========================================================
# HTML DASHBOARD
# =========================================================

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT OTC M1</title>

<style>
* {
    box-sizing: border-box;
}

body {
    margin: 0;
    padding: 13px;
    background: #07111f;
    color: #f4f7ff;
    font-family: Arial, sans-serif;
}

.wrap {
    max-width: 950px;
    margin: auto;
}

.header {
    text-align: center;
    padding: 17px 5px;
}

.header h1 {
    color: #51d9ff;
    font-size: 29px;
    margin: 0;
    letter-spacing: 2px;
}

.header p {
    color: #91a6c0;
    font-size: 12px;
}

.panel {
    background: #111f32;
    border: 1px solid #263d59;
    border-radius: 15px;
    padding: 15px;
    margin-bottom: 13px;
}

.status {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
}

.dot {
    width: 10px;
    height: 10px;
    border-radius: 50%;
    display: inline-block;
    background: #f0b94c;
    margin-right: 7px;
}

.dot.online {
    background: #22dc9a;
}

.dot.offline {
    background: #ff596b;
}

.small {
    color: #9aadc6;
    font-size: 12px;
    line-height: 1.5;
}

.big-signal {
    min-height: 175px;
    background: #091625;
    border-radius: 13px;
    margin-top: 13px;
    padding: 20px 10px;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    text-align: center;
}

.signal {
    font-size: clamp(55px, 16vw, 92px);
    line-height: 1;
    font-weight: 900;
    letter-spacing: 2px;
}

.up {
    color: #1fe39b;
}

.down {
    color: #ff5368;
}

.wait {
    color: #ffcb65;
}

button {
    width: 100%;
    padding: 18px;
    border: 0;
    border-radius: 13px;
    margin-top: 13px;
    background: #51d9ff;
    color: #07111f;
    font-size: 19px;
    font-weight: 900;
    cursor: pointer;
}

button:disabled {
    opacity: .55;
}

.metrics {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 9px;
}

.metric {
    padding: 13px;
    border-radius: 10px;
    background: #091625;
}

.metric strong {
    display: block;
    font-size: 23px;
    margin-top: 6px;
}

.badge {
    display: inline-block;
    background: #263e5c;
    color: #dcecff;
    padding: 5px 8px;
    border-radius: 7px;
    font-size: 11px;
}

.item {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 9px;
    border-bottom: 1px solid #263d59;
    padding: 12px 2px;
}

.item:last-child {
    border: 0;
}

.uptext {
    color: #20e39a;
    font-weight: bold;
}

.downtext {
    color: #ff596b;
    font-weight: bold;
}

.waittext {
    color: #ffcb65;
}

.error {
    color: #ff8795;
    font-size: 11px;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
}

.note {
    color: #a6b7cc;
    font-size: 12px;
    line-height: 1.6;
}

@media(min-width:600px) {
    .metrics {
        grid-template-columns: repeat(4, 1fr);
    }
}
</style>
</head>

<body>
<div class="wrap">

<div class="header">
    <h1>QX QUANT</h1>
    <p>100 SENSOR ADAPTIVE HYBRID · OTC M1</p>
</div>

<div class="panel">
    <div class="status">
        <div>
            <span id="dot" class="dot"></span>
            <strong id="connection">CONNECTING</strong>
        </div>
        <span class="badge">M1 TIMEFRAME</span>
    </div>
    <p class="small" id="message">
        Starting MarketQX feed...
    </p>
</div>

<div class="panel">
    <div class="small">LATEST TECHNICAL SIGNAL</div>

    <div class="big-signal">
        <div id="signal" class="signal wait">WAIT</div>
        <p id="pair" class="small">Waiting for market data</p>
        <div id="signalStatus" class="badge">NO SIGNAL</div>
    </div>

    <div class="metrics" style="margin-top:13px">
        <div class="metric">
            <span class="small">Confidence</span>
            <strong id="confidence">0%</strong>
        </div>
        <div class="metric">
            <span class="small">Candles</span>
            <strong id="candleCount">0</strong>
        </div>
        <div class="metric">
            <span class="small">Scanner votes</span>
            <strong id="scannerVotes">0/30</strong>
        </div>
        <div class="metric">
            <span class="small">Confirm votes</span>
            <strong id="confirmVotes">0/70</strong>
        </div>
    </div>

    <button id="startButton" onclick="startScan()">
        ⭐ START / GENERATE
    </button>

    <p class="note" id="reason">
        Signal appears when market data supports a direction.
    </p>
</div>

<div class="panel">
    <strong>MARKET STATUS</strong>
    <div class="metrics" style="margin-top:12px">
        <div class="metric">
            <span class="small">OTC Pairs</span>
            <strong id="pairs">0</strong>
        </div>
        <div class="metric">
            <span class="small">Live Ticks</span>
            <strong id="ticks">0</strong>
        </div>
        <div class="metric">
            <span class="small">Stored Candles</span>
            <strong id="candles">0</strong>
        </div>
        <div class="metric">
            <span class="small">Scanned</span>
            <strong id="scanned">0</strong>
        </div>
    </div>
</div>

<div class="panel">
    <strong>USD/BDT OTC STATUS</strong>
    <p id="usdStatus" class="small">
        Checking actual MarketQX instruments...
    </p>
</div>

<div class="panel">
    <strong>CONFIRMED SIGNALS</strong>
    <div id="signals" class="small" style="margin-top:10px">
        No confirmed signals yet.
    </div>
</div>

<div class="panel">
    <strong>PRELIMINARY PREVIEWS</strong>
    <div id="previews" class="small" style="margin-top:10px">
        No previews yet.
    </div>
</div>

<div class="panel">
    <strong>RECENT SIGNAL HISTORY</strong>
    <div id="history" class="small" style="margin-top:10px">
        No history yet.
    </div>
</div>

<div class="panel">
    <strong>ENGINE INFORMATION</strong>
    <p class="note">
        Engine: 30 Scanner + 70 Confirmation<br>
        Total technical votes: 100<br>
        Timeframe: M1<br>
        Feed: MarketQX<br>
        Mode: Signal only<br>
        Auto trading: Disabled
    </p>
</div>

<div class="panel">
    <strong>DIAGNOSTICS</strong>
    <p id="error" class="error">No errors reported.</p>
</div>

<p class="note" style="text-align:center">
    Technical signals only. Confidence is not a guarantee.
    No broker login. No automatic trading.
</p>

</div>

<script>
const $ = id => document.getElementById(id);

function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, ch => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    })[ch]);
}

function signalClass(value) {
    if (value === "UP") return "up";
    if (value === "DOWN") return "down";
    return "wait";
}

function voteText(up, down, total) {
    return `${up || 0} UP / ${down || 0} DOWN`;
}

function renderList(id, items, isHistory=false) {
    const root = $(id);

    if (!items || !items.length) {
        root.textContent = "No results yet.";
        return;
    }

    root.innerHTML = items.slice(0, 25).map(x => {
        const direction = x.signal || "WAIT";
        const cls = direction === "UP"
            ? "uptext"
            : direction === "DOWN"
            ? "downtext"
            : "waittext";

        const name = esc(x.asset || x.pair || "Unknown");
        const status = esc(x.status || "");
        const confidence = Number(x.confidence || 0);

        return `
        <div class="item">
            <div>
                <strong>${name}</strong>
                <div class="small">${status}</div>
            </div>
            <div style="text-align:right">
                <strong class="${cls}">${esc(direction)}</strong>
                <div class="small">${confidence}%</div>
            </div>
        </div>`;
    }).join("");
}

function render(data) {
    const connected = data.connection === "CONNECTED";

    $("connection").textContent =
        data.connection || "CONNECTING";

    $("dot").className = connected
        ? "dot online"
        : data.connection === "ERROR"
        ? "dot offline"
        : "dot";

    $("message").textContent =
        data.message || "Waiting...";

    $("pairs").textContent = data.pair_count || 0;
    $("ticks").textContent = data.ticks || 0;
    $("candles").textContent = data.candles || 0;
    $("scanned").textContent = data.scanned || 0;

    const result = data.latest;

    if (result) {
        const direction = result.signal || "WAIT";

        $("signal").textContent = direction;
        $("signal").className =
            "signal " + signalClass(direction);

        $("pair").textContent =
            result.asset || "Unknown pair";

        $("signalStatus").textContent =
            result.status || "WAIT";

        $("confidence").textContent =
            (result.confidence || 0) + "%";

        $("candleCount").textContent =
            result.candles || 0;

        $("scannerVotes").textContent =
            `${result.scanner_up || 0} UP / ${result.scanner_down || 0} DOWN`;

        $("confirmVotes").textContent =
            `${result.confirmation_up || 0} UP / ${result.confirmation_down || 0}`;

        $("reason").textContent =
            result.reason || "";
    } else {
        $("signal").textContent = "WAIT";
        $("signal").className = "signal wait";
        $("pair").textContent = "No directional consensus";
        $("signalStatus").textContent = "WAITING";
        $("confidence").textContent = "0%";
        $("candleCount").textContent = "0";
        $("scannerVotes").textContent = "0/30";
        $("confirmVotes").textContent = "0/70";
        $("reason").textContent =
            "Waiting for sufficient genuine closed M1 candles.";
    }

    if (data.usd_bdt_available) {
        $("usdStatus").textContent =
            "Available: " + data.usd_bdt_pair;
    } else {
        $("usdStatus").textContent =
            "USD/BDT OTC was not found in the actual MarketQX instrument list. No substitute pair will be used.";
    }

    renderList("signals", data.signals || []);
    renderList("previews", data.previews_list || []);
    renderList("history", data.history || [], true);

    $("error").textContent =
        data.last_error || "No errors reported.";

    $("startButton").disabled =
        !connected || !!data.busy;

    $("startButton").textContent =
        data.busy
        ? "SCANNING..."
        : connected
        ? "⭐ START / GENERATE"
        : "WAITING FOR FEED";
}

async function refresh() {
    try {
        const response = await fetch("/api/state", {
            cache: "no-store"
        });

        if (!response.ok) {
            throw new Error("HTTP " + response.status);
        }

        const data = await response.json();
        render(data);

    } catch (error) {
        $("message").textContent =
            "Dashboard connection error: " + error.message;
    }
}

async function startScan() {
    const button = $("startButton");

    button.disabled = true;
    button.textContent = "REQUESTING SCAN...";

    try {
        const response = await fetch("/api/scan", {
            method: "POST",
            cache: "no-store"
        });

        const data = await response.json();

        $("message").textContent =
            data.message || "Scan requested.";

    } catch (error) {
        $("message").textContent =
            "Scan request failed: " + error.message;
    }

    setTimeout(refresh, 500);
}

refresh();
setInterval(refresh, 2000);
</script>

</body>
</html>
"""


# =========================================================
# HTTP SERVER
# =========================================================

class DashboardHandler(BaseHTTPRequestHandler):

    def log_message(self, format, *args):
        log("HTTP:", format % args)

    def send_data(self, code, data, content_type):
        body = (
            data.encode("utf-8")
            if isinstance(data, str)
            else data
        )

        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()

        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path

        if path == "/":
            return self.send_data(
                200,
                HTML,
                "text/html; charset=utf-8"
            )

        if path in ("/api/state", "/api/status"):
            return self.send_data(
                200,
                json_bytes(get_state()),
                "application/json; charset=utf-8"
            )

        if path in ("/api/health", "/health"):
            return self.send_data(
                200,
                json_bytes(get_health()),
                "application/json; charset=utf-8"
            )

        if path == "/api/catalog":
            return self.send_data(
                200,
                json_bytes({
                    "pairs": state["pairs"],
                    "count": state["pair_count"],
                    "usd_bdt_available": state["usd_bdt_available"],
                    "usd_bdt_pair": state["usd_bdt_pair"],
                }),
                "application/json; charset=utf-8"
            )

        if path == "/api/journal":
            return self.send_data(
                200,
                json_bytes(list(history)),
                "application/json; charset=utf-8"
            )

        if path == "/favicon.ico":
            return self.send_data(204, b"", "image/x-icon")

        return self.send_data(
            404,
            json_bytes({"error": "Not Found"}),
            "application/json; charset=utf-8"
        )

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/scan":
            fs = get_feed_status()

            if not fs.get("connected"):
                return self.send_data(
                    503,
                    json_bytes({
                        "ok": False,
                        "message": "Feed is not connected. Please wait."
                    }),
                    "application/json; charset=utf-8"
                )

            scan_event.set()

            return self.send_data(
                200,
                json_bytes({
                    "ok": True,
                    "message": "Scan request accepted."
                }),
                "application/json; charset=utf-8"
            )

        if path == "/api/analyze":
            length = safe_int(
                self.headers.get("Content-Length", 0)
            )

            if length > 10000:
                return self.send_data(
                    413,
                    json_bytes({"error": "Request too large"}),
                    "application/json; charset=utf-8"
                )

            try:
                raw = self.rfile.read(length) if length else b"{}"
                payload = json.loads(raw.decode("utf-8"))
                asset = str(payload.get("asset", "")).strip()

                if not asset:
                    raise ValueError("Missing asset")

                fs = get_feed_status()

                if not fs.get("connected"):
                    raise RuntimeError("Feed is not connected")

                if asset not in (fs.get("assets") or []):
                    raise ValueError("Unknown OTC instrument")

                result = analyze_pair(
                    asset,
                    feed,
                    period=PERIOD
                )

                return self.send_data(
                    200,
                    json_bytes(result),
                    "application/json; charset=utf-8"
                )

            except Exception as exc:
                return self.send_data(
                    400,
                    json_bytes({
                        "error": str(exc)
                    }),
                    "application/json; charset=utf-8"
                )

        return self.send_data(
            404,
            json_bytes({"error": "Not Found"}),
            "application/json; charset=utf-8"
        )


# =========================================================
# MAIN
# =========================================================

def main():

    global server, worker_thread

    log("Starting QX QUANT dashboard...")
    log("Engine:", ENGINE_NAME)
    log("Timeframe: M1")

    initialize_feed()

    worker_thread = threading.Thread(
        target=dashboard_worker,
        daemon=True,
        name="qx-dashboard-worker"
    )

    worker_thread.start()

    server = ThreadingHTTPServer(
        ("0.0.0.0", PORT),
        DashboardHandler
    )

    server.daemon_threads = True

    log("DASHBOARD STARTED ON PORT:", PORT)

    try:
        server.serve_forever(poll_interval=0.5)

    except KeyboardInterrupt:
        log("Shutdown requested.")

    finally:
        stop_event.set()

        try:
            server.server_close()
        except Exception:
            pass

        if feed is not None:
            try:
                feed.close()
            except Exception:
                pass

        if store is not None:
            try:
                store.close()
            except Exception:
                pass

        log("Dashboard stopped.")


if __name__ == "__main__":
    main()