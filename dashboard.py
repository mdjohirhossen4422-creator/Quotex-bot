#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA
30 Scanner + 70 Confirmation
M1 OTC Signal Dashboard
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

HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 15
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

ENGINE_NAME = "30+70 ADAPTIVE CONSENSUS"

lock = threading.RLock()
scan_lock = threading.Lock()

feed = None
store = None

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
    "results": [],
    "signal_count": 0,
    "last_scan": 0,
    "scan_meta": {},
    "error": ""
}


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


def direction_of(value):
    value = str(value or "").upper().strip()

    if value in ("UP", "CALL", "BUY", "BULLISH"):
        return "UP"

    if value in ("DOWN", "PUT", "SELL", "BEARISH"):
        return "DOWN"

    return ""


def get_feed_status():
    if feed is None:
        return {}

    try:
        result = feed.status()
        return result if isinstance(result, dict) else {}
    except Exception:
        return {}


def update_feed_state():
    info = get_feed_status()

    connected = info.get(
        "connected",
        info.get("connection", False)
    )

    assets = info.get("assets") or info.get("pairs") or []

    if not isinstance(assets, list):
        assets = []

    ticks = safe_int(
        info.get("ticks", info.get("database_ticks", 0))
    )

    candles = safe_int(
        info.get("candles", info.get("database_candles", 0))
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
        result = report.get("results", [])
        return result if isinstance(result, list) else []

    return []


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

    bias = (
        direction_of(item.get("bias"))
        or direction_of(item.get("preview"))
    )

    result["pair"] = (
        item.get("pair")
        or item.get("asset")
        or item.get("symbol")
        or "UNKNOWN"
    )

    result["direction"] = direction or "WAIT"
    result["bias"] = bias
    result["confidence"] = safe_float(
        item.get("confidence", item.get("score", 0))
    )
    result["agreement"] = safe_float(
        item.get("agreement", item.get("consensus", 0))
    )

    result["status"] = str(
        item.get("status", "WAIT")
    ).upper()

    return result


def start_feed():
    global feed, store

    while True:
        try:
            with lock:
                state["connection"] = "STARTING"
                state["error"] = ""

            os.makedirs(
                os.path.dirname(DB_PATH) or ".",
                exist_ok=True
            )

            store = candle_store.CandleStore(path=DB_PATH)

            feed = candle_store.MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=store,
                wait_instruments=75,
                verbose=True
            )

            print("MULTIFEED STARTED", flush=True)

            while True:
                update_feed_state()
                time.sleep(3)

        except Exception as exc:
            print(
                "FEED ERROR:",
                traceback.format_exc(),
                flush=True
            )

            with lock:
                state["connection"] = "ERROR"
                state["error"] = str(exc)

            time.sleep(FEED_RETRY)


def run_scan():
    if not scan_lock.acquire(blocking=False):
        return False

    try:
        with lock:
            state["busy"] = True
            state["error"] = ""

        update_feed_state()

        if feed is None:
            state["error"] = "Feed is not initialized"
            return False

        info = get_feed_status()
        assets = info.get("assets") or state.get("assets") or []

        if not assets:
            state["error"] = "No OTC pairs available"
            return False

        report = scanner.scan_all(
            assets=assets,
            feed=feed,
            engine="hybrid",
            top=300,
            include_neutral=True,
            period=PERIOD
        )

        raw_results = extract_results(report)

        results = []
        signals = []

        for item in raw_results:
            normalized = normalize_result(item)

            if not normalized:
                continue

            results.append(normalized)

            # Only genuinely confirmed signals enter this list.
            if (
                normalized["direction"] in ("UP", "DOWN")
                and normalized["status"] not in (
                    "WAIT", "PREVIEW", "NEUTRAL"
                )
            ):
                signals.append(normalized)

        scan_meta = {}
        if isinstance(report, dict):
            scan_meta = report.get("scan_meta", {})

        with lock:
            state["results"] = results
            state["signals"] = signals
            state["signal_count"] = len(signals)
            state["scan_meta"] = (
                scan_meta if isinstance(scan_meta, dict) else {}
            )
            state["last_scan"] = time.time()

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
            "pairs=", len(assets),
            "results=", len(results),
            "confirmed=", len(signals),
            flush=True
        )

        return True

    except Exception as exc:
        print("SCAN ERROR:", traceback.format_exc(), flush=True)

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
            print(traceback.format_exc(), flush=True)

        time.sleep(SCAN_INTERVAL)


def get_state():
    update_feed_state()

    with lock:
        result = dict(state)
        result["assets"] = list(state["assets"])
        result["results"] = list(state["results"])
        result["signals"] = list(state["signals"])
        result["scan_meta"] = dict(state["scan_meta"])
        result["history"] = list(history)

    return result


HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QUOTEX 100 AI ULTRA</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#080d18;color:#f1f5f9;font-family:Arial}
header{text-align:center;padding:18px;background:#101a2c}
h1{font-size:23px;color:#38bdf8;margin:0}
.sub{font-size:12px;color:#94a3b8;margin-top:7px}
.container{max-width:900px;margin:auto;padding:12px}
.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:9px}
.card{background:#111c2e;border:1px solid #26354c;border-radius:12px;padding:13px}
.label{font-size:11px;color:#94a3b8}
.value{font-size:21px;font-weight:bold;margin-top:7px}
.signal{margin-top:14px;min-height:190px;border-radius:16px;
background:#101a2c;border:1px solid #26354c;display:flex;
flex-direction:column;align-items:center;justify-content:center;padding:15px}
.signal-title{font-size:13px;color:#94a3b8}
.signal-value{font-size:58px;font-weight:900;margin:12px 0}
.up{color:#22c55e}.down{color:#fb7185}.wait{color:#facc15}
.preview{font-size:13px;color:#facc15}
button{width:100%;border:0;border-radius:12px;padding:18px;
margin-top:13px;background:#0ea5e9;color:white;font-size:19px;
font-weight:bold}
button:disabled{opacity:.5}
.small{font-size:11px;color:#94a3b8;margin-top:6px}
.section{margin-top:14px}
h3{font-size:15px;color:#38bdf8}
table{width:100%;border-collapse:collapse;font-size:12px}
td,th{padding:10px 6px;text-align:left;border-bottom:1px solid #26354c}
th{color:#94a3b8}
.error{color:#fb7185;font-size:12px;margin-top:8px}
.notice{margin-top:14px;padding:12px;background:#172338;
border-radius:10px;color:#cbd5e1;font-size:11px;line-height:1.6;text-align:center}
@media(max-width:420px){.value{font-size:18px}.signal-value{font-size:50px}}
</style>
</head>
<body>
<header>
<h1>QUOTEX 100 AI ULTRA</h1>
<div class="sub">30 SCANNER + 70 CONFIRMATION • OTC M1</div>
</header>

<div class="container">
<div class="grid">
<div class="card"><div class="label">CONNECTION</div><div class="value" id="connection">LOADING</div></div>
<div class="card"><div class="label">OTC PAIRS</div><div class="value" id="pairs">0</div></div>
<div class="card"><div class="label">LIVE TICKS</div><div class="value" id="ticks">0</div></div>
<div class="card"><div class="label">SAVED CANDLES</div><div class="value" id="candles">0</div></div>
<div class="card"><div class="label">SCANNER SENSORS</div><div class="value">30</div></div>
<div class="card"><div class="label">CONFIRMATION SENSORS</div><div class="value">70</div></div>
</div>

<div class="signal">
<div class="signal-title" id="signalTitle">LATEST SIGNAL</div>
<div class="signal-value wait" id="signal">WAIT</div>
<div id="pair">Waiting for scan...</div>
<div class="small" id="confidence">Confidence: --</div>
<div class="small" id="agreement">Agreement: --</div>
<div class="small" id="scanTime">Last scan: --</div>
</div>

<button id="startButton" onclick="startScan()">⭐ START / GENERATE SIGNAL</button>
<div class="small" id="buttonStatus">Press START to scan OTC market</div>
<div class="error" id="error"></div>

<div class="section card">
<h3>LIVE SCAN RESULTS</h3>
<div style="overflow-x:auto">
<table>
<thead><tr><th>PAIR</th><th>SIGNAL</th><th>STATUS</th><th>CONFIDENCE</th></tr></thead>
<tbody id="results"><tr><td colspan="4">Waiting...</td></tr></tbody>
</table>
</div>
</div>

<div class="section card">
<h3>CONFIRMED SIGNAL HISTORY</h3>
<div style="overflow-x:auto">
<table>
<thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>CONFIDENCE</th></tr></thead>
<tbody id="history"><tr><td colspan="4">No signals yet</td></tr></tbody>
</table>
</div>
</div>

<div class="notice">
ENGINE: 30+70 ADAPTIVE CONSENSUS<br>
TIMEFRAME: M1 • OTC MARKET<br>
SIGNAL ONLY • NO AUTO TRADING<br>
PREVIEW is preliminary. Confidence is not a guaranteed win rate.
</div>
</div>

<script>
let scanning=false;

function esc(v){
 return String(v??"").replace(/[&<>"']/g,c=>({
 "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"
 }[c]));
}
function pct(v){
 let n=Number(v||0);
 if(n<=1)n*=100;
 return n.toFixed(1)+"%";
}
function renderRows(items){
 if(!items.length)return '<tr><td colspan="4">No results</td></tr>';
 return items.slice(0,60).map(x=>{
  let d=x.direction==="WAIT"?(x.bias||"WAIT"):x.direction;
  let cls=d==="UP"?"up":d==="DOWN"?"down":"wait";
  let status=x.direction==="WAIT"&&x.bias?"PREVIEW":x.status;
  return `<tr><td>${esc(x.pair)}</td>
  <td class="${cls}">${esc(d)}</td>
  <td>${esc(status)}</td>
  <td>${pct(x.confidence)}</td></tr>`;
 }).join("");
}
function renderHistory(items){
 if(!items.length)return '<tr><td colspan="4">No confirmed signals yet</td></tr>';
 return items.slice(0,30).map(x=>{
  let cls=x.direction==="UP"?"up":"down";
  return `<tr><td>${esc(x.time)}</td><td>${esc(x.pair)}</td>
  <td class="${cls}">${esc(x.direction)}</td>
  <td>${pct(x.confidence)}</td></tr>`;
 }).join("");
}
async function refresh(){
 try{
  const r=await fetch("/api/state",{cache:"no-store"});
  const d=await r.json();

  document.getElementById("connection").textContent=d.connection||"UNKNOWN";
  document.getElementById("pairs").textContent=d.pairs||0;
  document.getElementById("ticks").textContent=d.ticks||0;
  document.getElementById("candles").textContent=d.candles||0;

  const confirmed=d.signals||[];
  const results=d.results||[];
  let latest=confirmed.length?confirmed[0]:null;
  let preview=null;

  if(!latest){
   preview=results.find(x=>
    x.bias==="UP"||x.bias==="DOWN"
   );
  }

  const shown=latest||preview;
  const el=document.getElementById("signal");

  if(shown){
   let direction=latest?latest.direction:shown.bias;
   el.textContent=direction;
   el.className="signal-value "+(direction==="UP"?"up":"down");
   document.getElementById("signalTitle").textContent=
    latest?"LATEST CONFIRMED SIGNAL":"PREVIEW ONLY — NOT CONFIRMED";
   document.getElementById("pair").textContent=shown.pair||"";
   document.getElementById("confidence").textContent=
    "Confidence: "+pct(shown.confidence);
   document.getElementById("agreement").textContent=
    "Agreement: "+pct(shown.agreement);
  }else{
   el.textContent="WAIT";
   el.className="signal-value wait";
   document.getElementById("signalTitle").textContent="NO DIRECTIONAL SIGNAL";
   document.getElementById("pair").textContent="Waiting for market data";
   document.getElementById("confidence").textContent="Confidence: --";
   document.getElementById("agreement").textContent="Agreement: --";
  }

  document.getElementById("scanTime").textContent=d.last_scan?
   "Last scan: "+new Date(d.last_scan*1000).toLocaleTimeString():
   "Last scan: --";

  document.getElementById("results").innerHTML=renderRows(results);
  document.getElementById("history").innerHTML=renderHistory(d.history||[]);
  document.getElementById("error").textContent=d.error||"";

  if(d.busy){
   document.getElementById("buttonStatus").textContent="Analyzing market...";
  }else if(d.last_scan){
   document.getElementById("buttonStatus").textContent="Scanner ready";
  }
 }catch(e){
  document.getElementById("connection").textContent="OFFLINE";
 }
}
async function startScan(){
 if(scanning)return;
 scanning=true;
 const b=document.getElementById("startButton");
 b.disabled=true;
 b.textContent="SCANNING...";
 document.getElementById("buttonStatus").textContent="30+70 sensors scanning...";
 try{
  const r=await fetch("/api/scan",{method:"POST",cache:"no-store"});
  const d=await r.json();
  if(!d.ok)document.getElementById("error").textContent=
   d.state?.error||"Scan could not complete";
 }catch(e){
  document.getElementById("error").textContent=e.message;
 }finally{
  scanning=false;
  b.disabled=false;
  b.textContent="⭐ START / GENERATE SIGNAL";
  await refresh();
 }
}
setInterval(refresh,2000);
refresh();
</script>
</body>
</html>
"""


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
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path

        if path == "/":
            body = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/api/state":
            self.send_json(get_state())
            return

        if path == "/api/health":
            self.send_json({"ok": True, "service": ENGINE_NAME})
            return

        if path == "/api/catalog":
            self.send_json({
                "assets": state["assets"],
                "pairs": state["pairs"]
            })
            return

        if path == "/api/journal":
            self.send_json({"history": list(history)})
            return

        self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path in ("/api/scan", "/api/analyze"):
            success = run_scan()
            self.send_json({
                "ok": success,
                "state": get_state()
            })
            return

        self.send_json({"error": "Not found"}, 404)

    def log_message(self, fmt, *args):
        print("HTTP:", fmt % args, flush=True)


def main():
    print("=" * 50, flush=True)
    print("QUOTEX 100 AI ULTRA STARTING", flush=True)
    print("ENGINE:", ENGINE_NAME, flush=True)
    print("TIMEFRAME: M1", flush=True)
    print("PORT:", PORT, flush=True)
    print("=" * 50, flush=True)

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

    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    print("DASHBOARD STARTED ON PORT", PORT, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()