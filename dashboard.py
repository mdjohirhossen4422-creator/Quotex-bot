#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA
30 Scanner + 70 Confirmation
M1 OTC Live Signal Dashboard
Signal only. No auto trading.
"""

from __future__ import annotations

import os
import json
import time
import threading
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import candle_store
import scan as scanner


# =========================================================
# CONFIG
# =========================================================

HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "10000"))

PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 15

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

ENGINE_NAME = "30+70 ADAPTIVE CONSENSUS"

MAX_HISTORY = 150

# =========================================================
# GLOBAL STATE
# =========================================================

lock = threading.RLock()
scan_lock = threading.Lock()

feed = None
store = None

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

    "signal_count": 0,
    "signals": [],
    "results": [],

    "scan_meta": {},
    "last_scan": 0,

    "error": "",
    "message": (
        "Technical scores are not win probabilities. "
        "Signal only. No auto trading."
    )
}

history = deque(maxlen=MAX_HISTORY)


# =========================================================
# HELPERS
# =========================================================

def safe_int(value, default=0):
    try:
        return int(value or 0)
    except Exception:
        return default


def safe_float(value, default=0.0):
    try:
        return float(value)
    except Exception:
        return default


def get_feed_status():
    global feed

    if feed is None:
        return {}

    try:
        result = feed.status()
        if isinstance(result, dict):
            return result
    except Exception:
        pass

    return {}


def update_feed_state():
    global feed

    info = get_feed_status()

    connected = info.get(
        "connected",
        info.get("connection", False)
    )

    assets = (
        info.get("assets")
        or info.get("pairs")
        or []
    )

    if not isinstance(assets, list):
        assets = []

    ticks = safe_int(
        info.get("ticks",
        info.get("database_ticks", 0))
    )

    candles = safe_int(
        info.get("candles",
        info.get("database_candles", 0))
    )

    with lock:
        if connected is True or str(connected).upper() in (
            "CONNECTED", "TRUE", "1"
        ):
            state["connection"] = "CONNECTED"
        elif state["connection"] != "ERROR":
            state["connection"] = "DISCONNECTED"

        if assets:
            state["assets"] = assets
            state["pairs"] = len(assets)

        state["ticks"] = ticks
        state["candles"] = candles


def extract_results(report):
    if isinstance(report, list):
        return report

    if isinstance(report, dict):
        results = report.get("results", [])
        if isinstance(results, list):
            return results

    return []


def is_direction(value):
    value = str(value or "").upper().strip()

    if value in ("UP", "CALL", "BUY", "BULLISH"):
        return "UP"

    if value in ("DOWN", "PUT", "SELL", "BEARISH"):
        return "DOWN"

    return ""


def normalize_result(item):
    if not isinstance(item, dict):
        return None

    direction = (
        is_direction(item.get("signal"))
        or is_direction(item.get("direction"))
        or is_direction(item.get("type"))
        or is_direction(item.get("action"))
    )

    result = dict(item)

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

    return result


def confirmed_signals(results):
    output = []

    for item in results:
        if not isinstance(item, dict):
            continue

        direction = is_direction(
            item.get("direction")
            or item.get("signal")
            or item.get("type")
            or item.get("action")
        )

        status = str(item.get("status", "")).upper()

        if direction and status not in ("WAIT", "PREVIEW", "NEUTRAL"):
            normalized = normalize_result(item)
            if normalized:
                output.append(normalized)

    return output


# =========================================================
# FEED STARTUP
# =========================================================

def start_feed():
    global feed, store

    while True:
        try:
            with lock:
                state["connection"] = "STARTING"
                state["error"] = ""

            os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

            store = candle_store.CandleStore(path=DB_PATH)

            feed = candle_store.MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=store,
                wait_instruments=75,
                verbose=True
            )

            # MultiFeed manages its own feed worker.
            # Do not start a second websocket connection here.

            while True:
                update_feed_state()
                time.sleep(3)

        except Exception as exc:
            error_text = traceback.format_exc()

            print("MULTIFEED START ERROR:", error_text, flush=True)

            with lock:
                state["connection"] = "ERROR"
                state["error"] = str(exc)

            time.sleep(FEED_RETRY)


# =========================================================
# SCANNER
# =========================================================

def run_scan():
    global feed

    if not scan_lock.acquire(blocking=False):
        return False

    try:
        with lock:
            state["busy"] = True
            state["error"] = ""

        update_feed_state()

        if feed is None:
            with lock:
                state["error"] = "Feed is not initialized"
            return False

        info = get_feed_status()

        assets = (
            info.get("assets")
            or state.get("assets")
            or []
        )

        if not assets:
            with lock:
                state["error"] = "No OTC pairs available"
            return False

        # Run the supplied 30+70 scanner.
        report = scanner.scan_all(
            assets=assets,
            feed=feed,
            engine="hybrid",
            top=300,
            include_neutral=True,
            period=PERIOD
        )

        results = extract_results(report)

        normalized = []

        for item in results:
            value = normalize_result(item)
            if value:
                normalized.append(value)

        signals = confirmed_signals(normalized)

        scan_meta = {}

        if isinstance(report, dict):
            scan_meta = report.get("scan_meta", {})

        with lock:
            state["results"] = normalized
            state["signals"] = signals
            state["signal_count"] = len(signals)
            state["scan_meta"] = (
                scan_meta if isinstance(scan_meta, dict) else {}
            )
            state["last_scan"] = time.time()

            for item in signals:
                history.appendleft({
                    "time": time.strftime("%H:%M:%S"),
                    "pair": item.get("pair"),
                    "direction": item.get("direction"),
                    "confidence": item.get("confidence"),
                    "agreement": item.get("agreement")
                })

        print(
            "SCAN COMPLETE:",
            "pairs=", len(assets),
            "results=", len(normalized),
            "signals=", len(signals),
            flush=True
        )

        return True

    except Exception as exc:
        error_text = traceback.format_exc()

        print("SCAN ERROR:", error_text, flush=True)

        with lock:
            state["error"] = str(exc)

        return False

    finally:
        with lock:
            state["busy"] = False

        scan_lock.release()


def scanner_worker():
    while True:
        try:
            if feed is not None:
                run_scan()
        except Exception:
            print("SCANNER WORKER ERROR:", traceback.format_exc(), flush=True)

        time.sleep(SCAN_INTERVAL)


# =========================================================
# API STATE
# =========================================================

def get_state():
    update_feed_state()

    with lock:
        result = dict(state)
        result["assets"] = list(state["assets"])
        result["signals"] = list(state["signals"])
        result["results"] = list(state["results"])
        result["scan_meta"] = dict(state["scan_meta"])
        result["history"] = list(history)

    return result


# =========================================================
# DASHBOARD HTML
# =========================================================

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QUOTEX 100 AI ULTRA</title>

<style>
*{box-sizing:border-box}
body{
    margin:0;
    background:#080d18;
    color:#f1f5f9;
    font-family:Arial,sans-serif;
}
header{
    padding:18px 12px;
    text-align:center;
    background:#101a2c;
    border-bottom:1px solid #26354c;
}
h1{font-size:23px;margin:0;color:#38bdf8}
.sub{font-size:12px;color:#94a3b8;margin-top:7px}
.container{max-width:950px;margin:auto;padding:12px}
.grid{
    display:grid;
    grid-template-columns:repeat(2,1fr);
    gap:9px;
}
.card{
    background:#111c2e;
    border:1px solid #26354c;
    border-radius:12px;
    padding:13px;
}
.label{font-size:11px;color:#94a3b8}
.value{font-size:21px;font-weight:bold;margin-top:7px}
.status{color:#22c55e}
.signal{
    margin-top:14px;
    min-height:180px;
    border-radius:16px;
    border:1px solid #26354c;
    background:#101a2c;
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    padding:15px;
}
.signal-title{font-size:13px;color:#94a3b8}
.signal-value{
    font-size:58px;
    font-weight:900;
    margin:12px 0;
    color:#facc15;
}
.up{color:#22c55e}
.down{color:#fb7185}
.wait{color:#facc15}
button{
    width:100%;
    border:0;
    border-radius:12px;
    padding:18px;
    margin-top:13px;
    background:#0ea5e9;
    color:white;
    font-size:19px;
    font-weight:bold;
    cursor:pointer;
}
button:disabled{opacity:.5}
.section{margin-top:15px}
.section h3{font-size:15px;color:#38bdf8}
table{width:100%;border-collapse:collapse;font-size:12px}
td,th{
    padding:10px 6px;
    text-align:left;
    border-bottom:1px solid #26354c;
}
th{color:#94a3b8}
.small{font-size:11px;color:#94a3b8}
.notice{
    margin-top:14px;
    padding:12px;
    border-radius:10px;
    background:#172338;
    color:#cbd5e1;
    font-size:11px;
    line-height:1.6;
    text-align:center;
}
.error{color:#fb7185;font-size:12px;margin-top:8px}
@media(max-width:420px){
    .value{font-size:18px}
    .signal-value{font-size:50px}
}
</style>
</head>

<body>

<header>
    <h1>QUOTEX 100 AI ULTRA</h1>
    <div class="sub">30 SCANNER + 70 CONFIRMATION • OTC M1</div>
</header>

<div class="container">

    <div class="grid">
        <div class="card">
            <div class="label">CONNECTION</div>
            <div class="value status" id="connection">LOADING</div>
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
            <div class="label">CONFIRMATION SENSORS</div>
            <div class="value">70</div>
        </div>
    </div>

    <div class="signal">
        <div class="signal-title">LATEST CONFIRMED SIGNAL</div>
        <div class="signal-value wait" id="signal">WAIT</div>
        <div id="pair">Waiting for scan...</div>
        <div class="small" id="confidence">Confidence: --</div>
        <div class="small" id="agreement">Agreement: --</div>
        <div class="small" id="scanTime">Last scan: --</div>
    </div>

    <button id="startButton" onclick="startScan()">
        ⭐ START / GENERATE SIGNAL
    </button>

    <div class="small" id="buttonStatus" style="text-align:center;margin-top:8px">
        Press START to scan the OTC market
    </div>

    <div class="error" id="error"></div>

    <div class="section card">
        <h3>LIVE SCAN RESULTS</h3>
        <div style="overflow-x:auto">
        <table>
            <thead>
                <tr>
                    <th>PAIR</th>
                    <th>SIGNAL</th>
                    <th>CONFIDENCE</th>
                    <th>AGREEMENT</th>
                </tr>
            </thead>
            <tbody id="results">
                <tr><td colspan="4">Waiting for scanner...</td></tr>
            </tbody>
        </table>
        </div>
    </div>

    <div class="section card">
        <h3>SIGNAL HISTORY</h3>
        <div style="overflow-x:auto">
        <table>
            <thead>
                <tr>
                    <th>TIME</th>
                    <th>PAIR</th>
                    <th>DIRECTION</th>
                    <th>CONFIDENCE</th>
                </tr>
            </thead>
            <tbody id="history">
                <tr><td colspan="4">No signals yet</td></tr>
            </tbody>
        </table>
        </div>
    </div>

    <div class="notice">
        ENGINE: 30+70 ADAPTIVE CONSENSUS<br>
        TIMEFRAME: M1 • OTC MARKET<br>
        SIGNAL ONLY • NO AUTO TRADING<br>
        Technical confidence is not a guaranteed win rate or profit.
    </div>

</div>

<script>
let scanning = false;

function number(v){
    return Number(v || 0).toLocaleString();
}

function percent(v){
    let n = Number(v || 0);
    if(n <= 1) n *= 100;
    return n.toFixed(1) + "%";
}

function escapeHtml(value){
    return String(value ?? "").replace(/[&<>"']/g, c => ({
        "&":"&amp;",
        "<":"&lt;",
        ">":"&gt;",
        '"':"&quot;",
        "'":"&#39;"
    }[c]));
}

function renderRows(items){
    if(!items || !items.length){
        return '<tr><td colspan="4">No scan results yet</td></tr>';
    }

    return items.slice(0,60).map(x => {
        let direction = String(
            x.direction || x.signal || x.type || "WAIT"
        ).toUpperCase();

        let cls = direction === "UP" ? "up" :
                  direction === "DOWN" ? "down" : "wait";

        return `<tr>
            <td>${escapeHtml(x.pair || x.asset || "UNKNOWN")}</td>
            <td class="${cls}">${escapeHtml(direction)}</td>
            <td>${percent(x.confidence)}</td>
            <td>${percent(x.agreement)}</td>
        </tr>`;
    }).join("");
}

function renderHistory(items){
    if(!items || !items.length){
        return '<tr><td colspan="4">No confirmed signals yet</td></tr>';
    }

    return items.slice(0,30).map(x => {
        let direction = String(x.direction || "").toUpperCase();
        let cls = direction === "UP" ? "up" : "down";

        return `<tr>
            <td>${escapeHtml(x.time)}</td>
            <td>${escapeHtml(x.pair)}</td>
            <td class="${cls}">${escapeHtml(direction)}</td>
            <td>${percent(x.confidence)}</td>
        </tr>`;
    }).join("");
}

async function refresh(){
    try{
        const response = await fetch("/api/state", {cache:"no-store"});
        const data = await response.json();

        document.getElementById("connection").textContent =
            data.connection || "UNKNOWN";

        document.getElementById("pairs").textContent =
            number(data.pairs);

        document.getElementById("ticks").textContent =
            number(data.ticks);

        document.getElementById("candles").textContent =
            number(data.candles);

        const signals = data.signals || [];
        const latest = signals.length ? signals[0] : null;

        const signalElement = document.getElementById("signal");

        if(latest){
            const direction = String(latest.direction || "WAIT").toUpperCase();

            signalElement.textContent = direction;
            signalElement.className = "signal-value " +
                (direction === "UP" ? "up" : "down");

            document.getElementById("pair").textContent =
                latest.pair || "";

            document.getElementById("confidence").textContent =
                "Confidence: " + percent(latest.confidence);

            document.getElementById("agreement").textContent =
                "Agreement: " + percent(latest.agreement);
        }else{
            signalElement.textContent = "WAIT";
            signalElement.className = "signal-value wait";
            document.getElementById("pair").textContent =
                "No confirmed signal";
            document.getElementById("confidence").textContent =
                "Confidence: --";
            document.getElementById("agreement").textContent =
                "Agreement: --";
        }

        document.getElementById("scanTime").textContent =
            data.last_scan ?
            "Last scan: " + new Date(data.last_scan * 1000).toLocaleTimeString() :
            "Last scan: --";

        document.getElementById("results").innerHTML =
            renderRows(data.results || []);

        document.getElementById("history").innerHTML =
            renderHistory(data.history || []);

        document.getElementById("error").textContent =
            data.error || "";

        if(data.busy){
            document.getElementById("buttonStatus").textContent =
                "Scanner is analyzing...";
        }else if(data.last_scan){
            document.getElementById("buttonStatus").textContent =
                "Scanner ready";
        }

    }catch(e){
        document.getElementById("connection").textContent = "OFFLINE";
    }
}

async function startScan(){
    if(scanning) return;

    scanning = true;

    const button = document.getElementById("startButton");
    button.disabled = true;
    button.textContent = "SCANNING...";

    document.getElementById("buttonStatus").textContent =
        "30 scanner + 70 confirmation sensors working...";

    try{
        await fetch("/api/scan", {
            method:"POST",
            cache:"no-store"
        });

        await refresh();

    }catch(e){
        document.getElementById("error").textContent =
            "Scan request failed: " + e.message;
    }finally{
        scanning = false;
        button.disabled = false;
        button.textContent = "⭐ START / GENERATE SIGNAL";
        await refresh();
    }
}

setInterval(refresh, 2000);
refresh();
</script>

</body>
</html>
"""


# =========================================================
# HTTP SERVER
# =========================================================

class DashboardHandler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200):
        body = json.dumps(
            data,
            ensure_ascii=False,
            default=str
        ).encode("utf-8")

        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_html(self):
        body = HTML.encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path

        if path == "/":
            self.send_html()
            return

        if path == "/api/state":
            self.send_json(get_state())
            return

        if path == "/api/health":
            self.send_json({
                "ok": True,
                "service": "QUOTEX 100 AI ULTRA"
            })
            return

        if path == "/api/catalog":
            self.send_json({
                "assets": state["assets"],
                "pairs": state["pairs"]
            })
            return

        if path == "/api/journal":
            self.send_json({
                "history": list(history)
            })
            return

        self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/scan":
            success = run_scan()

            self.send_json({
                "ok": success,
                "state": get_state()
            })

            return

        if path == "/api/analyze":
            success = run_scan()

            self.send_json({
                "ok": success,
                "state": get_state()
            })

            return

        self.send_json({"error": "Not found"}, 404)

    def log_message(self, format, *args):
        print(
            "HTTP:",
            format % args,
            flush=True
        )


# =========================================================
# MAIN
# =========================================================

def main():
    print("=" * 55, flush=True)
    print("QUOTEX 100 AI ULTRA STARTING", flush=True)
    print("ENGINE:", ENGINE_NAME, flush=True)
    print("TIMEFRAME: M1", flush=True)
    print("PORT:", PORT, flush=True)
    print("=" * 55, flush=True)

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

    print(
        "DASHBOARD STARTED ON PORT",
        PORT,
        flush=True
    )

    server.serve_forever()


if __name__ == "__main__":
    main()