#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX 100 AI ULTRA
30 scanner sensors + 70 confirmation sensors
M1 OTC signal dashboard — signal only, no broker login or auto trading.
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
    "error": "",
}


def safe_int(value, default=0):
    try:
        return int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return default


def safe_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return default


def direction_of(value):
    value = str(value or "").strip().upper()
    if value in ("UP", "CALL", "BUY", "BULLISH"):
        return "UP"
    if value in ("DOWN", "PUT", "SELL", "BEARISH"):
        return "DOWN"
    return ""


def get_feed_status():
    current = feed
    if current is None:
        return {}
    try:
        result = current.status()
        return result if isinstance(result, dict) else {}
    except Exception as exc:
        return {"connection": "ERROR", "error": str(exc)}


def update_feed_state():
    info = get_feed_status()
    connection = str(info.get("connection", "")).upper()
    connected = info.get("connected", connection == "CONNECTED")
    assets = info.get("assets") or []
    if not isinstance(assets, list):
        assets = []

    with state_lock:
        if connected is True or str(connected).upper() in ("TRUE", "1", "CONNECTED"):
            state["connection"] = "CONNECTED"
        elif connection in ("CONNECTING", "RECONNECTING", "STARTING"):
            state["connection"] = connection
        elif connection == "ERROR":
            state["connection"] = "ERROR"
        else:
            state["connection"] = "DISCONNECTED"

        # Keep the last known pair list during a brief reconnect.
        if assets:
            state["assets"] = list(assets)
            state["pairs"] = len(assets)

        state["ticks"] = safe_int(info.get("database_ticks", info.get("ticks", 0)))
        state["candles"] = safe_int(info.get("database_candles", info.get("candles", 0)))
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
    bias = direction_of(item.get("bias")) or direction_of(item.get("preview"))
    result["pair"] = item.get("pair") or item.get("asset") or item.get("symbol") or "UNKNOWN"
    result["direction"] = direction or "WAIT"
    result["bias"] = bias
    result["confidence"] = safe_float(item.get("confidence", item.get("score", 0)))
    result["agreement"] = safe_float(item.get("agreement", item.get("consensus", 0)))
    result["status"] = str(item.get("status", "WAIT")).upper()
    return result


def start_feed():
    global feed, store
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

    while True:
        try:
            with state_lock:
                state["connection"] = "STARTING"
                state["error"] = ""

            # The feed class owns its reconnect loop; do not recreate it on
            # every socket disconnect.
            store = candle_store.CandleStore(path=DB_PATH)
            feed = candle_store.MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=store,
                wait_instruments=75,
                verbose=True,
                retry_seconds=12,
            )
            print("MULTIFEED SUPERVISOR STARTED", flush=True)

            while True:
                update_feed_state()
                time.sleep(3)

        except Exception as exc:
            print("FEED INITIALIZATION ERROR:", traceback.format_exc(), flush=True)
            with state_lock:
                state["connection"] = "ERROR"
                state["error"] = str(exc)
            time.sleep(12)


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
                state["error"] = "Feed is not initialized yet"
            return False

        info = get_feed_status()
        assets = info.get("assets") or []
        if not assets:
            with state_lock:
                state["error"] = "No OTC pairs available. Feed is reconnecting or waiting for instruments."
                state["results"] = []
                state["signals"] = []
                state["signal_count"] = 0
            return False

        report = scanner.scan_all(
            assets=assets,
            feed=current_feed,
            engine="hybrid",
            top=300,
            include_neutral=True,
            period=PERIOD,
        )
        raw_results = report.get("results", []) if isinstance(report, dict) else report
        results = []
        signals = []

        for item in raw_results if isinstance(raw_results, list) else []:
            normalized = normalize_result(item)
            if normalized is None:
                continue
            results.append(normalized)
            # The scanner's CONFIRMED label is required; preview/bias is never
            # promoted to a confirmed trading direction.
            if (
                normalized["direction"] in ("UP", "DOWN")
                and normalized["status"] == "CONFIRMED"
            ):
                signals.append(normalized)

        meta = report.get("scan_meta", {}) if isinstance(report, dict) else {}
        with state_lock:
            state["results"] = results
            state["signals"] = signals
            state["signal_count"] = len(signals)
            state["scan_meta"] = meta if isinstance(meta, dict) else {}
            state["last_scan"] = time.time()
            for item in signals:
                history.appendleft({
                    "time": time.strftime("%H:%M:%S"),
                    "pair": item["pair"],
                    "direction": item["direction"],
                    "confidence": item["confidence"],
                    "agreement": item["agreement"],
                })

        print(
            "SCAN COMPLETE:",
            "pairs=", len(assets),
            "results=", len(results),
            "confirmed=", len(signals),
            "ready=", report.get("ready", 0) if isinstance(report, dict) else "?",
            "waiting=", report.get("waiting", 0) if isinstance(report, dict) else "?",
            flush=True,
        )
        return True

    except Exception as exc:
        print("SCAN ERROR:", traceback.format_exc(), flush=True)
        with state_lock:
            state["error"] = str(exc)
        return False

    finally:
        with state_lock:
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


def get_state():
    update_feed_state()
    with state_lock:
        result = dict(state)
        result["assets"] = list(state["assets"])
        result["results"] = list(state["results"])
        result["signals"] = list(state["signals"])
        result["scan_meta"] = dict(state["scan_meta"])
        result["history"] = list(history)
    return result


HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#080d18">
<title>QUOTEX 100 AI ULTRA</title>
<style>
:root{color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;background:#080d18;color:#f1f5f9;font-family:Arial, sans-serif}
header{text-align:center;padding:18px 12px;background:#101a2c;border-bottom:1px solid #26354c}
h1{font-size:22px;color:#38bdf8;margin:0}
.sub{font-size:11px;color:#94a3b8;margin-top:7px}
.container{max-width:900px;margin:auto;padding:12px}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}
.card{background:#111c2e;border:1px solid #26354c;border-radius:12px;padding:13px;min-width:0}
.label{font-size:10px;color:#94a3b8;letter-spacing:.5px}
.value{font-size:20px;font-weight:bold;margin-top:7px;overflow-wrap:anywhere}
.signal{margin-top:13px;min-height:190px;border-radius:16px;background:#101a2c;border:1px solid #26354c;display:flex;flex-direction:column;align-items:center;justify-content:center;padding:15px;text-align:center}
.signal-title{font-size:12px;color:#94a3b8}
.signal-value{font-size:58px;font-weight:900;margin:10px 0}
.up{color:#22c55e}.down{color:#fb7185}.wait{color:#facc15}
.small{font-size:11px;color:#94a3b8;margin-top:6px;overflow-wrap:anywhere}
button{width:100%;border:0;border-radius:12px;padding:17px;margin-top:12px;background:#0284c7;color:white;font-size:18px;font-weight:bold}
button:disabled{opacity:.55}
.section{margin-top:13px}
h3{font-size:14px;color:#38bdf8;margin:0 0 10px}
.table-wrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;font-size:12px;min-width:360px}
td,th{padding:10px 6px;text-align:left;border-bottom:1px solid #26354c;white-space:nowrap}
th{color:#94a3b8}
.error{color:#fb7185;font-size:12px;margin-top:8px;line-height:1.5}
.notice{margin-top:13px;padding:12px;background:#172338;border-radius:10px;color:#cbd5e1;font-size:11px;line-height:1.6;text-align:center}
.statusline{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap}
@media(max-width:380px){h1{font-size:19px}.value{font-size:17px}.signal-value{font-size:50px}.container{padding:9px}}
</style>
</head>
<body>
<header>
<h1>QUOTEX 100 AI ULTRA</h1>
<div class="sub">30 SCANNER + 70 CONFIRMATION • OTC M1</div>
</header>
<main class="container">
<div class="grid">
<div class="card"><div class="label">FEED CONNECTION</div><div class="value" id="connection">STARTING</div></div>
<div class="card"><div class="label">OTC PAIRS</div><div class="value" id="pairs">0</div></div>
<div class="card"><div class="label">LIVE TICKS SAVED</div><div class="value" id="ticks">0</div></div>
<div class="card"><div class="label">CANDLES SAVED</div><div class="value" id="candles">0</div></div>
<div class="card"><div class="label">SCANNER SENSORS</div><div class="value">30</div></div>
<div class="card"><div class="label">CONFIRMATION SENSORS</div><div class="value">70</div></div>
</div>

<section class="signal">
<div class="signal-title" id="signalTitle">LATEST CONFIRMED SIGNAL</div>
<div class="signal-value wait" id="signal">WAIT</div>
<div id="pair">Waiting for market data...</div>
<div class="small" id="confidence">Confidence: --</div>
<div class="small" id="agreement">Agreement: --</div>
<div class="small" id="scanTime">Last scan: --</div>
</section>

<button id="startButton" onclick="startScan()">⭐ START / GENERATE SIGNAL</button>
<div class="small statusline"><span id="buttonStatus">Automatic scan runs every few seconds.</span><span id="readyStatus">Ready pairs: --</span></div>
<div class="error" id="error"></div>

<section class="section card">
<h3>LIVE SCAN RESULTS</h3>
<div class="table-wrap"><table>
<thead><tr><th>PAIR</th><th>DIRECTION</th><th>STATUS</th><th>CONFIDENCE</th><th>CANDLES</th></tr></thead>
<tbody id="results"><tr><td colspan="5">Waiting for feed...</td></tr></tbody>
</table></div>
</section>

<section class="section card">
<h3>CONFIRMED SIGNAL HISTORY</h3>
<div class="table-wrap"><table>
<thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>CONFIDENCE</th></tr></thead>
<tbody id="history"><tr><td colspan="4">No confirmed signals yet</td></tr></tbody>
</table></div>
</section>

<div class="notice">
ENGINE: 30 SCANNER + 70 CONFIRMATION SENSORS<br>
TIMEFRAME: M1 • OTC MARKET<br>
SIGNAL ONLY • NO AUTO TRADING<br>
WAIT means the technical filters did not agree. Confidence is a technical score, not a guaranteed win rate.
</div>
</main>
<script>
let scanning=false;
function esc(v){return String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));}
function pct(v){let n=Number(v||0);if(n<=1)n*=100;return n.toFixed(1)+"%";}
function renderRows(items){
 if(!items.length)return '<tr><td colspan="5">No scan results yet</td></tr>';
 return items.slice(0,60).map(x=>{
  const d=x.direction==="WAIT"?(x.bias||"WAIT"):x.direction;
  const cls=d==="UP"?"up":d==="DOWN"?"down":"wait";
  const status=x.status||"WAIT";
  return `<tr><td>${esc(x.pair)}</td><td class="${cls}">${esc(d)}</td><td>${esc(status)}</td><td>${pct(x.confidence)}</td><td>${esc(x.candles??"--")}</td></tr>`;
 }).join("");
}
function renderHistory(items){
 if(!items.length)return '<tr><td colspan="4">No confirmed signals yet</td></tr>';
 return items.slice(0,30).map(x=>{
  const cls=x.direction==="UP"?"up":"down";
  return `<tr><td>${esc(x.time)}</td><td>${esc(x.pair)}</td><td class="${cls}">${esc(x.direction)}</td><td>${pct(x.confidence)}</td></tr>`;
 }).join("");
}
async function refresh(){
 try{
  const response=await fetch("/api/state",{cache:"no-store"});
  if(!response.ok)throw new Error("HTTP "+response.status);
  const d=await response.json();
  document.getElementById("connection").textContent=d.connection||"UNKNOWN";
  document.getElementById("pairs").textContent=d.pairs||0;
  document.getElementById("ticks").textContent=d.ticks||0;
  document.getElementById("candles").textContent=d.candles||0;
  document.getElementById("readyStatus").textContent="Ready pairs: "+(d.scan_meta?.ready??"--");

  const confirmed=d.signals||[];
  const results=d.results||[];
  const latest=confirmed.length?confirmed[0]:null;
  const el=document.getElementById("signal");
  if(latest){
   const direction=latest.direction;
   el.textContent=direction;
   el.className="signal-value "+(direction==="UP"?"up":"down");
   document.getElementById("signalTitle").textContent="LATEST CONFIRMED SIGNAL";
   document.getElementById("pair").textContent=latest.pair||"";
   document.getElementById("confidence").textContent="Confidence score: "+pct(latest.confidence);
   document.getElementById("agreement").textContent="Sensor agreement: "+pct(latest.agreement);
  }else{
   el.textContent="WAIT";
   el.className="signal-value wait";
   document.getElementById("signalTitle").textContent="NO CONFIRMED SIGNAL";
   document.getElementById("pair").textContent="No pair passed all confirmation filters";
   document.getElementById("confidence").textContent="Confidence score: --";
   document.getElementById("agreement").textContent="Sensor agreement: --";
  }
  document.getElementById("scanTime").textContent=d.last_scan?"Last scan: "+new Date(d.last_scan*1000).toLocaleTimeString():"Last scan: --";
  document.getElementById("results").innerHTML=renderRows(results);
  document.getElementById("history").innerHTML=renderHistory(d.history||[]);
  document.getElementById("error").textContent=d.error||"";
  if(d.busy)document.getElementById("buttonStatus").textContent="Analyzing market...";
  else if(d.last_scan)document.getElementById("buttonStatus").textContent="Scanner active • automatic refresh";
  else document.getElementById("buttonStatus").textContent="Waiting for first scan...";
 }catch(e){
  document.getElementById("connection").textContent="OFFLINE";
  document.getElementById("error").textContent="Dashboard API error: "+e.message;
 }
}
async function startScan(){
 if(scanning)return;
 scanning=true;
 const button=document.getElementById("startButton");
 button.disabled=true;
 button.textContent="SCANNING...";
 document.getElementById("buttonStatus").textContent="30+70 sensors scanning OTC pairs...";
 try{
  const response=await fetch("/api/scan",{method:"POST",cache:"no-store"});
  const data=await response.json();
  if(!data.ok)document.getElementById("error").textContent=data.state?.error||"Scan did not complete. Check feed connection.";
  await refresh();
 }catch(e){
  document.getElementById("error").textContent="Scan request failed: "+e.message;
 }finally{
  scanning=false;
  button.disabled=false;
  button.textContent="⭐ START / GENERATE SIGNAL";
 }
}
setInterval(refresh,2000);
refresh();
</script>
</body>
</html>"""


class DashboardHandler(BaseHTTPRequestHandler):
    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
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
        elif path == "/api/state":
            self.send_json(get_state())
        elif path == "/api/health":
            self.send_json({"ok": True, "service": ENGINE_NAME, "timeframe": "M1"})
        elif path == "/api/catalog":
            current = get_state()
            self.send_json({"assets": current["assets"], "pairs": current["pairs"]})
        elif path == "/api/journal":
            self.send_json({"history": get_state()["history"]})
        else:
            self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path
        if path in ("/api/scan", "/api/analyze"):
            ok = run_scan()
            self.send_json({"ok": ok, "state": get_state()})
        else:
            self.send_json({"error": "Not found"}, 404)

    def log_message(self, fmt, *args):
        print("HTTP:", fmt % args, flush=True)


def main():
    print("=" * 55, flush=True)
    print("QUOTEX 100 AI ULTRA STARTING", flush=True)
    print("ENGINE:", ENGINE_NAME, flush=True)
    print("TIMEFRAME: M1 | PORT:", PORT, flush=True)
    print("SIGNAL ONLY — NO AUTO TRADING", flush=True)
    print("=" * 55, flush=True)

    threading.Thread(target=start_feed, daemon=True, name="MarketQX-Feed").start()
    threading.Thread(target=scanner_worker, daemon=True, name="Signal-Scanner").start()

    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    server.daemon_threads = True
    print("DASHBOARD STARTED ON PORT", PORT, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()