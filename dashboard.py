#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - TWO PAIR OTC M1 DASHBOARD
AUD/CHF OTC + USD/BDT OTC
30 Scanner + 70 Confirmation

Signal only. No broker login. No auto trading.
"""

from __future__ import annotations

import os
import re
import json
import time
import threading
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from candle_store import CandleStore, MultiFeed
from scan import scan_all, analyze_pair


# =========================================================
# CONFIG
# =========================================================

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 12
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

ENGINE_NAME = "30 SCANNER + 70 CONFIRMATION"

TARGETS = {
    "AUDCHFOTC": {
        "label": "AUD/CHF OTC",
        "key": "aud_chf",
    },
    "USDBDTOTC": {
        "label": "USD/BDT OTC",
        "key": "usd_bdt",
    },
}


# =========================================================
# GLOBAL STATE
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

    "target_pairs": {},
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
    "message": "Starting MarketQX feed...",
}


# =========================================================
# HELPERS
# =========================================================

def log(*args):
    print("[QX QUANT]", *args, flush=True)


def json_bytes(data):
    return json.dumps(
        data,
        ensure_ascii=False,
        default=str
    ).encode("utf-8")


def safe_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def normalize_symbol(value):
    """AUDCHF_otc and AUD/CHF_otc normalize to AUDCHFOTC."""
    return re.sub(
        r"[^A-Z0-9]",
        "",
        str(value or "").upper()
    )


def find_target_assets(assets):
    """
    Return only actual MarketQX symbols matching the two targets.
    Never invent a symbol if it is absent from the feed.
    """
    found = {}

    for asset in assets or []:
        normalized = normalize_symbol(asset)

        if normalized in TARGETS:
            found[normalized] = str(asset)

    return found


def get_feed_status():
    if feed is None:
        return {
            "connection": "CONNECTING",
            "connected": False,
            "assets": [],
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
# FEED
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
            # Do not call feed.run().
            feed = MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=store,
                wait_instruments=75,
                verbose=True,
                retry_seconds=FEED_RETRY,
            )

            log("MarketQX feed worker created.")

    except Exception:
        error = traceback.format_exc()

        with lock:
            state["connection"] = "ERROR"
            state["last_error"] = error
            state["message"] = "Feed initialization failed."

        log(error)


def update_feed_state():
    fs = get_feed_status()

    assets = fs.get("assets") or []
    targets = find_target_assets(assets)

    target_status = {}

    for normalized, config in TARGETS.items():
        actual_symbol = targets.get(normalized)

        target_status[config["key"]] = {
            "label": config["label"],
            "available": bool(actual_symbol),
            "asset": actual_symbol,
        }

    with lock:
        state["connection"] = fs.get(
            "connection",
            "CONNECTING"
        )

        state["pairs"] = list(assets)
        state["pair_count"] = len(assets)
        state["target_pairs"] = target_status

        state["ticks"] = safe_int(
            fs.get("ticks")
        )

        state["candles"] = safe_int(
            fs.get(
                "database_candles",
                fs.get("candles", 0)
            )
        )

        if fs.get("error"):
            state["last_error"] = fs.get("error")

        if fs.get("connected"):
            if targets:
                state["message"] = (
                    "MarketQX connected. Checking selected pairs."
                )
            else:
                state["message"] = (
                    "Feed connected, but selected pairs were not found."
                )
        else:
            state["message"] = (
                "Waiting for MarketQX feed connection..."
            )


# =========================================================
# SCANNER
# =========================================================

def run_scan(selected_asset=None):
    fs = get_feed_status()

    if not fs.get("connected"):
        update_feed_state()

        with lock:
            state["busy"] = False
            state["message"] = "WAIT - MarketQX feed is not connected."

        return False

    assets = fs.get("assets") or []
    targets = find_target_assets(assets)

    if selected_asset:
        if selected_asset not in targets.values():
            with lock:
                state["busy"] = False
                state["message"] = (
                    "Selected pair is not available in MarketQX."
                )
            return False

        scan_assets = [selected_asset]
    else:
        scan_assets = list(targets.values())

    if not scan_assets:
        with lock:
            state["busy"] = False
            state["message"] = (
                "AUD/CHF OTC and USD/BDT OTC not found in feed."
            )
            state["scanned"] = 0
            state["ready"] = 0
            state["previews"] = 0
            state["waiting"] = 0
            state["signals"] = []
            state["previews_list"] = []
            state["latest"] = None

        return False

    with lock:
        if state["busy"]:
            return False

        state["busy"] = True
        state["message"] = "Scanning selected OTC pairs..."

    try:
        report = scan_all(
            assets=scan_assets,
            feed=feed,
            engine="hybrid",
            top=10,
            include_neutral=True,
            period=PERIOD,
        )

        results = report.get("results", [])
        signals = report.get("signals", [])
        previews = report.get("previews", [])
        meta = report.get("scan_meta", {})

        signals.sort(
            key=lambda x: x.get("confidence", 0),
            reverse=True
        )

        previews.sort(
            key=lambda x: x.get("confidence", 0),
            reverse=True
        )

        candidates = signals + previews
        candidates.sort(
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

            state["signals"] = signals[:20]
            state["previews_list"] = previews[:20]
            state["latest"] = candidates[0] if candidates else None
            state["last_scan"] = time.time()

            for result in candidates:
                item = {
                    "asset": result.get("asset"),
                    "signal": result.get("signal"),
                    "status": result.get("status"),
                    "confidence": result.get("confidence"),
                    "time": time.time(),
                }

                previous = history[-1] if history else None

                if not previous or any(
                    previous.get(key) != item.get(key)
                    for key in (
                        "asset",
                        "signal",
                        "status",
                    )
                ):
                    history.append(item)

            if signals:
                state["message"] = (
                    f"{len(signals)} confirmed technical signal(s)."
                )
            elif previews:
                state["message"] = (
                    f"{len(previews)} preliminary preview(s)."
                )
            else:
                state["message"] = (
                    "No consensus. Waiting for more candle data."
                )

            state["last_error"] = None

        log(
            "SCAN COMPLETE:",
            len(results),
            "selected pairs;",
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
# WORKER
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

        except Exception:
            error = traceback.format_exc()

            with lock:
                state["last_error"] = error
                state["busy"] = False

            log("WORKER ERROR:", error)

        stop_event.wait(1)


# =========================================================
# API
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
        "target_pairs": result["target_pairs"],
        "ticks": result["ticks"],
        "candles": result["candles"],
        "scanned": result["scanned"],
        "ready": result["ready"],
        "previews": result["previews"],
        "waiting": result["waiting"],
        "last_error": result["last_error"],
        "message": result["message"],
    }


# =========================================================
# HTML
# =========================================================

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT - OTC M1</title>

<style>
*{box-sizing:border-box}
body{
    margin:0;padding:13px;background:#07111f;color:#f4f7ff;
    font-family:Arial,sans-serif
}
.wrap{max-width:850px;margin:auto}
.header{text-align:center;padding:15px 5px}
.header h1{color:#51d9ff;font-size:29px;margin:0;letter-spacing:2px}
.header p{color:#91a6c0;font-size:12px}
.panel{
    background:#111f32;border:1px solid #263d59;
    border-radius:15px;padding:15px;margin-bottom:13px
}
.small{color:#9aadc6;font-size:12px;line-height:1.5}
.status{display:flex;justify-content:space-between;align-items:center;gap:8px}
.dot{width:10px;height:10px;border-radius:50%;display:inline-block;
    background:#f0b94c;margin-right:7px}
.dot.online{background:#22dc9a}
.dot.offline{background:#ff596b}
.badge{display:inline-block;background:#263e5c;color:#dcecff;
    padding:5px 8px;border-radius:7px;font-size:11px}
select{
    width:100%;padding:15px;border-radius:10px;border:1px solid #36516e;
    background:#091625;color:white;font-size:17px;margin-top:10px
}
.big-signal{
    min-height:175px;background:#091625;border-radius:13px;
    margin-top:13px;padding:20px 10px;display:flex;flex-direction:column;
    align-items:center;justify-content:center;text-align:center
}
.signal{font-size:clamp(58px,17vw,96px);line-height:1;font-weight:900}
.up{color:#1fe39b}.down{color:#ff5368}.wait{color:#ffcb65}
button{
    width:100%;padding:18px;border:0;border-radius:13px;margin-top:13px;
    background:#51d9ff;color:#07111f;font-size:19px;font-weight:900
}
button:disabled{opacity:.5}
.metrics{display:grid;grid-template-columns:repeat(2,1fr);gap:9px}
.metric{padding:13px;border-radius:10px;background:#091625}
.metric strong{display:block;font-size:23px;margin-top:6px}
.item{display:flex;justify-content:space-between;gap:9px;
    border-bottom:1px solid #263d59;padding:12px 2px}
.uptext{color:#20e39a;font-weight:bold}
.downtext{color:#ff596b;font-weight:bold}
.waittext{color:#ffcb65}
.available{color:#20e39a}
.unavailable{color:#ff8795}
.note{color:#a6b7cc;font-size:12px;line-height:1.6}
.error{color:#ff8795;font-size:11px;white-space:pre-wrap;overflow-wrap:anywhere}
@media(min-width:600px){.metrics{grid-template-columns:repeat(4,1fr)}}
</style>
</head>

<body>
<div class="wrap">

<div class="header">
    <h1>QX QUANT</h1>
    <p>30 SCANNER + 70 CONFIRMATION · OTC M1</p>
</div>

<div class="panel">
    <div class="status">
        <div><span id="dot" class="dot"></span>
        <strong id="connection">CONNECTING</strong></div>
        <span class="badge">M1 TIMEFRAME</span>
    </div>
    <p id="message" class="small">Starting MarketQX...</p>
</div>

<div class="panel">
    <strong>SELECT OTC PAIR</strong>
    <select id="pairSelect" onchange="selectPair()">
        <option value="AUDCHF">AUD/CHF OTC</option>
        <option value="USDBDT">USD/BDT OTC</option>
    </select>
    <p id="pairAvailability" class="small">Checking MarketQX instruments...</p>

    <div class="big-signal">
        <div id="signal" class="signal wait">WAIT</div>
        <p id="pairName" class="small">Waiting for market data</p>
        <div id="signalStatus" class="badge">WAITING</div>
    </div>

    <div class="metrics" style="margin-top:13px">
        <div class="metric"><span class="small">Confidence</span>
            <strong id="confidence">0%</strong></div>
        <div class="metric"><span class="small">Candles</span>
            <strong id="candleCount">0</strong></div>
        <div class="metric"><span class="small">Scanner UP/DOWN</span>
            <strong id="scannerVotes">0 / 0</strong></div>
        <div class="metric"><span class="small">Confirm UP/DOWN</span>
            <strong id="confirmVotes">0 / 0</strong></div>
    </div>

    <button id="startButton" onclick="startScan()">⭐ START / GENERATE</button>
    <p id="reason" class="note">Signal appears when genuine market data supports a direction.</p>
</div>

<div class="panel">
    <strong>PAIR AVAILABILITY</strong>
    <div id="pairList" class="small" style="margin-top:10px">
        Checking selected pairs...
    </div>
</div>

<div class="panel">
    <strong>MARKET STATUS</strong>
    <div class="metrics" style="margin-top:12px">
        <div class="metric"><span class="small">OTC Pairs</span>
            <strong id="pairs">0</strong></div>
        <div class="metric"><span class="small">Live Ticks</span>
            <strong id="ticks">0</strong></div>
        <div class="metric"><span class="small">Stored Candles</span>
            <strong id="candles">0</strong></div>
        <div class="metric"><span class="small">Scanned</span>
            <strong id="scanned">0</strong></div>
    </div>
</div>

<div class="panel">
    <strong>CONFIRMED SIGNALS</strong>
    <div id="signals" class="small">No confirmed signals yet.</div>
</div>

<div class="panel">
    <strong>PRELIMINARY PREVIEWS</strong>
    <div id="previews" class="small">No previews yet.</div>
</div>

<div class="panel">
    <strong>RECENT HISTORY</strong>
    <div id="history" class="small">No history yet.</div>
</div>

<div class="panel">
    <strong>ENGINE INFORMATION</strong>
    <p class="note">
        30 Scanner + 70 Confirmation technical votes<br>
        Timeframe: M1<br>
        Selected pairs: AUD/CHF OTC and USD/BDT OTC<br>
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

let currentData = null;

function esc(v){
    return String(v ?? "").replace(/[&<>"']/g,c=>({
        "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"
    })[c]);
}

function selectedKey(){
    return $("pairSelect").value === "AUDCHF" ? "aud_chf" : "usd_bdt";
}

function selectedLabel(){
    return $("pairSelect").value === "AUDCHF"
        ? "AUD/CHF OTC" : "USD/BDT OTC";
}

function selectedAsset(){
    if(!currentData || !currentData.target_pairs) return null;
    const p = currentData.target_pairs[selectedKey()];
    return p && p.available ? p.asset : null;
}

function signalClass(v){
    if(v === "UP") return "up";
    if(v === "DOWN") return "down";
    return "wait";
}

function findResult(data){
    const asset = selectedAsset();
    if(!asset) return null;

    const all = [
        ...(data.signals || []),
        ...(data.previews_list || [])
    ];

    if(data.latest) all.push(data.latest);

    return all.find(x => x.asset === asset) || null;
}

function renderList(id,items){
    if(!items || !items.length){
        $(id).textContent = "No results yet.";
        return;
    }

    $(id).innerHTML = items.slice(0,20).map(x=>{
        const d=x.signal || "WAIT";
        const cls=d==="UP"?"uptext":d==="DOWN"?"downtext":"waittext";

        return `<div class="item">
            <div><strong>${esc(x.asset)}</strong>
            <div class="small">${esc(x.status || "")}</div></div>
            <div style="text-align:right">
            <strong class="${cls}">${esc(d)}</strong>
            <div class="small">${Number(x.confidence || 0)}%</div>
            </div>
        </div>`;
    }).join("");
}

function render(data){
    currentData = data;

    const connected = data.connection === "CONNECTED";

    $("connection").textContent = data.connection || "CONNECTING";
    $("dot").className = connected ? "dot online" :
        data.connection === "ERROR" ? "dot offline" : "dot";

    $("message").textContent = data.message || "Waiting...";
    $("pairs").textContent = data.pair_count || 0;
    $("ticks").textContent = data.ticks || 0;
    $("candles").textContent = data.candles || 0;
    $("scanned").textContent = data.scanned || 0;

    const targets = data.target_pairs || {};
    const aud = targets.aud_chf || {};
    const bdt = targets.usd_bdt || {};

    $("pairList").innerHTML =
        `<div class="item"><strong>AUD/CHF OTC</strong>
        <span class="${aud.available?'available':'unavailable'}">
        ${aud.available?'AVAILABLE':'NOT AVAILABLE'}</span></div>
        <div class="item"><strong>USD/BDT OTC</strong>
        <span class="${bdt.available?'available':'unavailable'}">
        ${bdt.available?'AVAILABLE':'NOT AVAILABLE'}</span></div>`;

    const asset = selectedAsset();
    const result = findResult(data);

    if(!asset){
        $("pairAvailability").textContent =
            selectedLabel() + " is not present in the actual MarketQX instrument list.";
        $("signal").textContent = "N/A";
        $("signal").className = "signal wait";
        $("pairName").textContent = selectedLabel();
        $("signalStatus").textContent = "NOT AVAILABLE";
        $("confidence").textContent = "0%";
        $("candleCount").textContent = "0";
        $("scannerVotes").textContent = "0 / 0";
        $("confirmVotes").textContent = "0 / 0";
        $("reason").textContent =
            "No substitute pair will be used. Waiting for the exact OTC instrument.";
    }else{
        $("pairAvailability").textContent =
            "Available: " + asset;

        if(result){
            const d = result.signal || "WAIT";

            $("signal").textContent = d;
            $("signal").className = "signal " + signalClass(d);
            $("pairName").textContent = result.asset;
            $("signalStatus").textContent = result.status || "WAIT";
            $("confidence").textContent = (result.confidence || 0) + "%";
            $("candleCount").textContent = result.candles || 0;

            $("scannerVotes").textContent =
                (result.scanner_up || 0) + " / " +
                (result.scanner_down || 0);

            $("confirmVotes").textContent =
                (result.confirmation_up || 0) + " / " +
                (result.confirmation_down || 0);

            $("reason").textContent = result.reason || "";
        }else{
            $("signal").textContent = "WAIT";
            $("signal").className = "signal wait";
            $("pairName").textContent = asset;
            $("signalStatus").textContent = "WAITING FOR ANALYSIS";
            $("confidence").textContent = "0%";
            $("candleCount").textContent = "0";
            $("scannerVotes").textContent = "0 / 0";
            $("confirmVotes").textContent = "0 / 0";
            $("reason").textContent =
                "Waiting for genuine closed M1 candles and scanner results.";
        }
    }

    renderList("signals",data.signals || []);
    renderList("previews",data.previews_list || []);
    renderList("history",data.history || []);

    $("error").textContent = data.last_error || "No errors reported.";

    $("startButton").disabled =
        !connected || !!data.busy || !asset;

    $("startButton").textContent = data.busy
        ? "SCANNING..."
        : !connected
        ? "WAITING FOR FEED"
        : !asset
        ? "PAIR NOT AVAILABLE"
        : "⭐ START / GENERATE";
}

async function refresh(){
    try{
        const r=await fetch("/api/state",{cache:"no-store"});
        if(!r.ok) throw new Error("HTTP "+r.status);
        render(await r.json());
    }catch(e){
        $("message").textContent="Dashboard connection error: "+e.message;
    }
}

function selectPair(){
    if(currentData) render(currentData);
}

async function startScan(){
    const asset = selectedAsset();

    if(!asset){
        $("message").textContent =
            "Selected pair is not available in MarketQX.";
        return;
    }

    $("startButton").disabled=true;
    $("startButton").textContent="REQUESTING SCAN...";

    try{
        const r=await fetch("/api/analyze",{
            method:"POST",
            headers:{"Content-Type":"application/json"},
            body:JSON.stringify({asset:asset}),
            cache:"no-store"
        });

        const data=await r.json();

        if(!r.ok){
            $("message").textContent=data.error || data.message || "Scan failed.";
        }else{
            if(currentData){
                const old=currentData;
                if(data.status==="CONFIRMED"){
                    old.signals=[...(old.signals||[]).filter(x=>x.asset!==asset),data];
                }else if(data.status==="PREVIEW"){
                    old.previews_list=[...(old.previews_list||[]).filter(x=>x.asset!==asset),data];
                }
                render({...old,latest:data});
            }
            $("message").textContent=data.reason || "Analysis complete.";
        }
    }catch(e){
        $("message").textContent="Scan request failed: "+e.message;
    }

    await refresh();
}

refresh();
setInterval(refresh,2000);
</script>
</body>
</html>
"""


# =========================================================
# HTTP SERVER
# =========================================================

class DashboardHandler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        log("HTTP:", fmt % args)

    def send_data(self, code, data, content_type):
        body = data.encode("utf-8") if isinstance(data, str) else data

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
                200, HTML, "text/html; charset=utf-8"
            )

        if path in ("/api/state", "/api/status"):
            return self.send_data(
                200, json_bytes(get_state()),
                "application/json; charset=utf-8"
            )

        if path in ("/api/health", "/health"):
            return self.send_data(
                200, json_bytes(get_health()),
                "application/json; charset=utf-8"
            )

        if path == "/api/catalog":
            data = get_state()
            return self.send_data(
                200,
                json_bytes({
                    "pairs": data["pairs"],
                    "target_pairs": data["target_pairs"],
                    "count": data["pair_count"],
                }),
                "application/json; charset=utf-8"
            )

        if path == "/api/journal":
            return self.send_data(
                200, json_bytes(list(history)),
                "application/json; charset=utf-8"
            )

        if path == "/favicon.ico":
            return self.send_data(204, b"", "image/x-icon")

        return self.send_data(
            404, json_bytes({"error": "Not Found"}),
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
                        "message": "MarketQX feed is not connected."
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
                    raise RuntimeError("MarketQX feed is not connected")

                targets = find_target_assets(fs.get("assets") or [])

                if asset not in targets.values():
                    raise ValueError(
                        "Selected pair is not available in MarketQX."
                    )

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
                    json_bytes({"error": str(exc)}),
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
    log("Target pairs: AUDCHF_otc + USDBDT_otc")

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