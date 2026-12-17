#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - USD/BDT OTC M1 SIGNAL DASHBOARD
30 Scanner + 70 Confirmation
Signal only. No broker login. No auto trading.
"""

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


# ==================================================
# CONFIG
# ==================================================

HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
SCAN_INTERVAL = 5
FEED_RETRY = 12

ENGINE = "30+70 ADAPTIVE CONSENSUS"
history = deque(maxlen=100)

lock = threading.RLock()
scan_lock = threading.Lock()

store = None
feed = None

scanner_enabled = False
scan_thread_running = False

state = {
    "running": False,
    "busy": False,
    "connection": "STARTING",
    "engine": ENGINE,
    "timeframe": "M1",
    "sensor_count": 100,
    "scanner_count": 30,
    "confirmation_count": 70,
    "selected_pair": "USD/BDT OTC",
    "pairs": 0,
    "assets": [],
    "ticks": 0,
    "candles": 0,
    "signal": "WAIT",
    "signals": [],
    "previews": [],
    "results": [],
    "signal_count": 0,
    "preview_count": 0,
    "ready": 0,
    "waiting": 0,
    "confidence": 0,
    "last_scan": 0,
    "error": "",
    "message": "Starting feed...",
    "scan_meta": {}
}


# ==================================================
# PAIR FILTER
# ==================================================

def find_usdbdt_otc(assets):
    """
    Match only a real USD/BDT OTC symbol received
    from MarketQX. Never invent a symbol.
    """

    for asset in assets or []:
        raw = str(asset).strip().upper()
        compact = "".join(
            ch for ch in raw if ch.isalnum()
        )

        if (
            compact.startswith("USDBDT")
            and compact.endswith("OTC")
        ):
            return str(asset)

    return None


# ==================================================
# FEED STATUS
# ==================================================

def feed_status():
    current = feed

    if current is None:
        return {}

    try:
        result = current.status()

        if isinstance(result, dict):
            return result

    except Exception as exc:
        return {
            "connection": "ERROR",
            "error": str(exc)
        }

    return {}


def update_status():
    info = feed_status()

    market_assets = info.get("assets") or []
    if not isinstance(market_assets, list):
        market_assets = []

    selected = find_usdbdt_otc(market_assets)

    connection = str(
        info.get("connection", "STARTING")
    ).upper()

    connected = bool(info.get("connected", False))

    with lock:
        state["connection"] = (
            "CONNECTED" if connected
            else connection
        )

        state["ticks"] = int(
            info.get(
                "database_ticks",
                info.get("ticks", 0)
            ) or 0
        )

        state["candles"] = int(
            info.get(
                "database_candles",
                info.get("candles", 0)
            ) or 0
        )

        state["assets"] = (
            [selected] if selected else []
        )

        state["pairs"] = 1 if selected else 0

        state["selected_pair"] = (
            selected
            if selected
            else "USD/BDT OTC NOT FOUND"
        )

        if selected:
            state["message"] = (
                "USD/BDT OTC feed detected"
            )
        else:
            state["message"] = (
                "Waiting for USD/BDT OTC in MarketQX feed"
            )

        if info.get("error"):
            state["error"] = str(info["error"])

    return info


# ==================================================
# START MARKET FEED
# ==================================================

def start_feed():
    global store, feed

    os.makedirs(
        os.path.dirname(DB_PATH) or ".",
        exist_ok=True
    )

    try:
        store = candle_store.CandleStore(
            path=DB_PATH
        )

        feed = candle_store.MultiFeed(
            assets=None,
            periods=[PERIOD],
            store=store,
            wait_instruments=75,
            verbose=True,
            retry_seconds=FEED_RETRY
        )

        print(
            "MARKETQX FEED STARTED",
            flush=True
        )

        while True:
            try:
                update_status()
            except Exception:
                print(
                    "STATUS ERROR:",
                    traceback.format_exc(),
                    flush=True
                )

            time.sleep(3)

    except Exception as exc:
        with lock:
            state["connection"] = "ERROR"
            state["error"] = str(exc)

        print(
            "FEED START ERROR:",
            traceback.format_exc(),
            flush=True
        )


# ==================================================
# SIGNAL SCANNER
# ==================================================

def run_scan():
    if not scan_lock.acquire(blocking=False):
        return False

    try:
        with lock:
            state["busy"] = True
            state["error"] = ""

        info = update_status()

        current_feed = feed

        if current_feed is None:
            with lock:
                state["error"] = (
                    "Market feed is not initialized"
                )
            return False

        assets = info.get("assets") or []
        selected = find_usdbdt_otc(assets)

        if not selected:
            with lock:
                state["signal"] = "WAIT"
                state["signals"] = []
                state["previews"] = []
                state["results"] = []
                state["signal_count"] = 0
                state["preview_count"] = 0
                state["ready"] = 0
                state["waiting"] = 0
                state["confidence"] = 0
                state["pairs"] = 0
                state["assets"] = []
                state["selected_pair"] = (
                    "USD/BDT OTC NOT FOUND"
                )
                state["error"] = (
                    "MarketQX does not currently advertise "
                    "a USD/BDT OTC instrument. "
                    "No other pair will be scanned."
                )

            return False

        report = scanner.scan_all(
            assets=[selected],
            feed=current_feed,
            engine="hybrid",
            top=1,
            include_neutral=True,
            period=PERIOD
        )

        if not isinstance(report, dict):
            raise RuntimeError(
                "Scanner returned an invalid response"
            )

        results = report.get("results") or []
        signals = report.get("signals") or []
        previews = report.get("previews") or []
        meta = report.get("scan_meta") or {}

        if not results:
            result = {
                "asset": selected,
                "pair": selected,
                "signal": "WAIT",
                "status": "WAIT",
                "type": "WAIT",
                "confidence": 0,
                "candles": 0,
                "reason": "Waiting for closed M1 candles"
            }
            results = [result]

        first = (
            signals[0] if signals
            else previews[0] if previews
            else results[0]
        )

        direction = str(
            first.get("signal", "WAIT")
        ).upper()

        if direction not in ("UP", "DOWN"):
            direction = "WAIT"

        confidence = int(
            first.get("confidence", 0) or 0
        )

        with lock:
            state["selected_pair"] = selected
            state["assets"] = [selected]
            state["pairs"] = 1

            state["results"] = results
            state["signals"] = signals
            state["previews"] = previews

            state["signal"] = direction
            state["confidence"] = confidence

            state["signal_count"] = len(signals)
            state["preview_count"] = len(previews)

            state["ready"] = int(
                meta.get("ready", len(signals)) or 0
            )

            state["waiting"] = int(
                meta.get("waiting", 0) or 0
            )

            state["scan_meta"] = meta
            state["last_scan"] = time.time()

            state["error"] = ""
            state["message"] = (
                first.get("reason", "Scan completed")
            )

            if direction in ("UP", "DOWN"):
                history.appendleft({
                    "time": time.time(),
                    "pair": selected,
                    "signal": direction,
                    "status": first.get(
                        "status",
                        first.get("type", "PREVIEW")
                    ),
                    "confidence": confidence
                })

        print(
            "USD/BDT SCAN:",
            direction,
            "CONFIDENCE:",
            confidence,
            flush=True
        )

        return True

    except Exception as exc:
        with lock:
            state["error"] = str(exc)

        print(
            "SCAN ERROR:",
            traceback.format_exc(),
            flush=True
        )

        return False

    finally:
        with lock:
            state["busy"] = False

        scan_lock.release()


# ==================================================
# BACKGROUND SCANNER
# ==================================================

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


def start_manual_scan():
    thread = threading.Thread(
        target=run_scan,
        daemon=True,
        name="USD-BDT-Manual-Scan"
    )
    thread.start()


# ==================================================
# API STATE
# ==================================================

def get_state():
    update_status()

    with lock:
        result = dict(state)

        for key in (
            "assets",
            "results",
            "signals",
            "previews"
        ):
            result[key] = list(state[key])

        result["history"] = list(history)
        result["scan_meta"] = dict(
            state["scan_meta"]
        )

        result["running"] = scanner_enabled

        return result


# ==================================================
# MOBILE DASHBOARD
# ==================================================

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport"
 content="width=device-width, initial-scale=1">

<title>USD/BDT OTC Signal</title>

<style>
* {
    box-sizing: border-box;
}

body {
    margin: 0;
    padding: 14px;
    background: #07111f;
    color: #f5f7fb;
    font-family: Arial, sans-serif;
}

.container {
    max-width: 650px;
    margin: auto;
}

.header {
    text-align: center;
    padding: 12px 4px 18px;
}

.header h1 {
    font-size: 25px;
    margin: 5px 0;
    font-weight: 900;
}

.subtitle {
    color: #a8b7cc;
    font-size: 13px;
}

.panel {
    background: #111e30;
    border: 1px solid #263750;
    border-radius: 17px;
    padding: 16px;
    margin-bottom: 13px;
}

.pair {
    text-align: center;
    font-size: 20px;
    font-weight: 900;
}

.timeframe {
    text-align: center;
    color: #a9bbd2;
    margin-top: 5px;
}

.signal-box {
    min-height: 205px;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    border-radius: 18px;
    margin-top: 15px;
    background: #202c3e;
    border: 2px solid #40516b;
}

.signal {
    font-size: 94px;
    font-weight: 1000;
    line-height: 1.1;
    letter-spacing: -4px;
}

.signal.up {
    color: #18e58a;
}

.signal.down {
    color: #ff5368;
}

.signal.wait {
    color: #ffc857;
}

.signal-status {
    font-size: 14px;
    margin-top: 9px;
    color: #d6dfed;
    text-align: center;
    padding: 0 10px;
}

.confidence {
    margin-top: 12px;
    font-size: 16px;
    font-weight: bold;
}

.buttons {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 10px;
    margin-top: 15px;
}

button {
    border: 0;
    border-radius: 12px;
    padding: 17px 8px;
    font-size: 16px;
    font-weight: 900;
    color: white;
    background: #1478ed;
}

button:disabled {
    opacity: .55;
}

.stop {
    background: #a93648;
}

.metrics {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 10px;
}

.metric {
    background: #0b1728;
    padding: 13px;
    border-radius: 12px;
}

.metric small {
    display: block;
    color: #9fb0c6;
    margin-bottom: 7px;
}

.metric strong {
    font-size: 20px;
}

.section-title {
    font-size: 16px;
    font-weight: 900;
    margin-bottom: 12px;
}

.row-item {
    background: #0b1728;
    padding: 12px;
    border-radius: 10px;
    margin-top: 8px;
    display: flex;
    justify-content: space-between;
    gap: 8px;
    font-size: 13px;
}

.up-text {
    color: #18e58a;
    font-weight: 900;
}

.down-text {
    color: #ff5368;
    font-weight: 900;
}

.wait-text {
    color: #ffc857;
    font-weight: 900;
}

.note {
    color: #9fb0c6;
    font-size: 12px;
    line-height: 1.6;
    text-align: center;
}

.error {
    color: #ff8795;
    font-size: 13px;
    overflow-wrap: anywhere;
}

#connection {
    font-weight: 900;
}

.footer {
    text-align: center;
    color: #8496ad;
    font-size: 11px;
    padding: 12px;
}
</style>
</head>

<body>
<div class="container">

<div class="header">
    <h1>QX QUANT</h1>
    <div class="subtitle">
        USD/BDT OTC • M1 • 30 SCANNER + 70 CONFIRMATION
    </div>
</div>

<div class="panel">

    <div class="pair" id="pair">
        USD/BDT OTC
    </div>

    <div class="timeframe">
        TIMEFRAME: M1
    </div>

    <div class="signal-box">

        <div class="signal wait" id="signal">
            WAIT
        </div>

        <div class="signal-status" id="signalStatus">
            Waiting for USD/BDT OTC market data
        </div>

        <div class="confidence" id="confidence">
            Confidence: 0%
        </div>

    </div>

    <div class="buttons">

        <button id="startButton"
          onclick="startScanner()">
            ⭐ START / GENERATE
        </button>

        <button id="scanButton"
          onclick="scanNow()">
            ⚡ SCAN NOW
        </button>

        <button class="stop"
          onclick="stopScanner()">
            STOP SCANNER
        </button>

        <button onclick="refresh()">
            ↻ REFRESH
        </button>

    </div>
</div>


<div class="panel">

    <div class="section-title">
        LIVE MARKET STATUS
    </div>

    <div class="metrics">

        <div class="metric">
            <small>Connection</small>
            <strong id="connection">STARTING</strong>
        </div>

        <div class="metric">
            <small>USD/BDT Pair</small>
            <strong id="pairs">0</strong>
        </div>

        <div class="metric">
            <small>Saved Ticks</small>
            <strong id="ticks">0</strong>
        </div>

        <div class="metric">
            <small>Saved Candles</small>
            <strong id="candles">0</strong>
        </div>

        <div class="metric">
            <small>Confirmed</small>
            <strong id="ready">0</strong>
        </div>

        <div class="metric">
            <small>Preview</small>
            <strong id="preview">0</strong>
        </div>

    </div>
</div>


<div class="panel">
    <div class="section-title">
        USD/BDT SIGNAL DETAILS
    </div>

    <div id="results">
        Waiting for scanner...
    </div>
</div>


<div class="panel">
    <div class="section-title">
        SIGNAL HISTORY
    </div>

    <div id="history">
        No signals yet.
    </div>
</div>


<div class="panel">
    <div class="section-title">
        SYSTEM MESSAGE
    </div>

    <div id="message" class="note">
        Starting...
    </div>

    <div id="error" class="error"></div>
</div>


<div class="footer">
    SIGNAL ONLY • NO AUTO TRADING<br>
    PREVIEW is preliminary. CONFIRMED is a technical filter.
    Confidence is not a guarantee of profit.
</div>

</div>


<script>
let busy = false;

function byId(id) {
    return document.getElementById(id);
}

function signalClass(value) {
    if (value === "UP") return "up";
    if (value === "DOWN") return "down";
    return "wait";
}

function safe(value) {
    return String(value ?? "").replace(
        /[&<>"']/g,
        ch => ({
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;"
        }[ch])
    );
}

function showSignal(data) {
    const value = String(
        data?.signal || "WAIT"
    ).toUpperCase();

    const signal = byId("signal");

    signal.textContent =
        ["UP", "DOWN"].includes(value)
        ? value
        : "WAIT";

    signal.className =
        "signal " + signalClass(value);

    byId("confidence").textContent =
        "Confidence: " +
        Number(data?.confidence || 0) + "%";

    const status =
        data?.status ||
        data?.type ||
        "WAIT";

    byId("signalStatus").textContent =
        data?.reason ||
        (status + " • M1");
}

function renderResults(rows) {
    if (!rows || !rows.length) {
        return "No USD/BDT data yet.";
    }

    return rows.map(item => {
        const signal = String(
            item.signal || "WAIT"
        ).toUpperCase();

        const cls =
            signal === "UP" ? "up-text" :
            signal === "DOWN" ? "down-text" :
            "wait-text";

        return `
        <div class="row-item">
            <div>
                <b>${safe(item.asset || item.pair || "USD/BDT OTC")}</b>
                <br>
                ${safe(item.status || item.type || "WAIT")}
                <br>
                <span>${safe(item.reason || "")}</span>
            </div>
            <div style="text-align:right">
                <b class="${cls}">${safe(signal)}</b>
                <br>
                ${Number(item.confidence || 0)}%
                <br>
                Candles: ${Number(item.candles || 0)}
            </div>
        </div>`;
    }).join("");
}

function renderHistory(rows) {
    if (!rows || !rows.length) {
        return "No signals yet.";
    }

    return rows.map(item => {
        const cls =
            item.signal === "UP" ? "up-text" :
            "down-text";

        const time = item.time
            ? new Date(item.time * 1000)
                .toLocaleTimeString()
            : "--";

        return `
        <div class="row-item">
            <span>${safe(time)}</span>
            <b class="${cls}">
                ${safe(item.signal)}
            </b>
            <span>${Number(item.confidence || 0)}%</span>
        </div>`;
    }).join("");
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

        byId("connection").textContent =
            data.connection || "UNKNOWN";

        byId("pairs").textContent =
            data.pairs || 0;

        byId("ticks").textContent =
            data.ticks || 0;

        byId("candles").textContent =
            data.candles || 0;

        byId("ready").textContent =
            data.ready || 0;

        byId("preview").textContent =
            data.preview_count || 0;

        byId("pair").textContent =
            data.selected_pair || "USD/BDT OTC";

        const confirmed =
            data.signals || [];

        const previews =
            data.previews || [];

        const results =
            data.results || [];

        const latest =
            confirmed[0] ||
            previews[0] ||
            results[0] ||
            null;

        showSignal(latest);

        byId("results").innerHTML =
            renderResults(results);

        byId("history").innerHTML =
            renderHistory(data.history || []);

        byId("message").textContent =
            data.message || "";

        byId("error").textContent =
            data.error || "";

    } catch (error) {
        byId("connection").textContent =
            "OFFLINE";

        byId("error").textContent =
            "API ERROR: " + error.message;
    }
}


async function postAction(path) {
    const response = await fetch(path, {
        method: "POST",
        cache: "no-store"
    });

    const data = await response.json();

    if (!response.ok) {
        throw Error(
            data.error || "HTTP " + response.status
        );
    }

    return data;
}


async function startScanner() {
    if (busy) return;

    busy = true;

    const button = byId("startButton");
    button.disabled = true;
    button.textContent = "STARTING...";

    try {
        const data = await postAction("/api/start");

        if (!data.ok) {
            byId("error").textContent =
                data.error || "Start failed";
        }

        await refresh();

    } catch (error) {
        byId("error").textContent =
            error.message;

    } finally {
        busy = false;
        button.disabled = false;
        button.textContent =
            "⭐ START / GENERATE";
    }
}


async function scanNow() {
    if (busy) return;

    busy = true;

    const button = byId("scanButton");
    button.disabled = true;
    button.textContent = "SCANNING...";

    try {
        const data = await postAction("/api/scan");

        if (!data.ok) {
            byId("error").textContent =
                data.error || "Scan failed";
        }

        await refresh();

    } catch (error) {
        byId("error").textContent =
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
        await refresh();
    } catch (error) {
        byId("error").textContent =
            error.message;
    }
}


setInterval(refresh, 2000);
refresh();

</script>
</body>
</html>
"""


# ==================================================
# HTTP SERVER
# ==================================================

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
                "service": ENGINE,
                "timeframe": "M1",
                "pair": "USD/BDT OTC"
            })

        elif path == "/api/catalog":
            data = get_state()
            self.send_json({
                "assets": data["assets"],
                "pairs": data["pairs"],
                "selected_pair": data["selected_pair"]
            })

        elif path == "/api/journal":
            self.send_json({
                "history": get_state()["history"]
            })

        else:
            self.send_json({
                "ok": False,
                "error": "Not found"
            }, 404)

    def do_POST(self):
        global scanner_enabled

        path = urlparse(self.path).path

        if path == "/api/start":
            scanner_enabled = True

            with lock:
                state["message"] = (
                    "USD/BDT OTC scanner started"
                )

            start_manual_scan()

            self.send_json({
                "ok": True,
                "accepted": True,
                "message": "Scan request accepted"
            })

        elif path == "/api/scan":
            scanner_enabled = True
            start_manual_scan()

            self.send_json({
                "ok": True,
                "accepted": True,
                "message": "Manual scan accepted"
            })

        elif path == "/api/stop":
            scanner_enabled = False

            with lock:
                state["message"] = (
                    "Scanner stopped. Feed remains connected."
                )

            self.send_json({
                "ok": True,
                "message": "Scanner stopped"
            })

        else:
            self.send_json({
                "ok": False,
                "error": "Not found"
            }, 404)

    def log_message(self, fmt, *args):
        print(
            "HTTP:",
            fmt % args,
            flush=True
        )


# ==================================================
# MAIN
# ==================================================

def main():
    print("=" * 55, flush=True)
    print("QX QUANT USD/BDT OTC DASHBOARD", flush=True)
    print("TIMEFRAME: M1", flush=True)
    print("ENGINE: 30 SCANNER + 70 CONFIRMATION", flush=True)
    print("SIGNAL ONLY - NO AUTO TRADING", flush=True)
    print("=" * 55, flush=True)

    threading.Thread(
        target=start_feed,
        daemon=True,
        name="MarketQX-Feed"
    ).start()

    threading.Thread(
        target=scanner_worker,
        daemon=True,
        name="USD-BDT-Scanner"
    ).start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        DashboardHandler
    )

    server.daemon_threads = True

    print(
        "DASHBOARD RUNNING ON PORT",
        PORT,
        flush=True
    )

    server.serve_forever()


if __name__ == "__main__":
    main()