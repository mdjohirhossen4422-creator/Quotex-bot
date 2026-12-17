#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUOTEX 100 AI ULTRA — M1 OTC signal-only dashboard."""
from __future__ import annotations
import json, os, threading, time, traceback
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
feed = store = None
history = deque(maxlen=150)
state = {
    "running": True, "busy": False, "connection": "STARTING",
    "timeframe": "M1", "engine": ENGINE_NAME, "sensor_count": 100,
    "scanner_count": 30, "confirmation_count": 70, "pairs": 0,
    "assets": [], "ticks": 0, "candles": 0, "signals": [],
    "previews": [], "results": [], "signal_count": 0,
    "preview_count": 0, "ready": 0, "waiting": 0,
    "last_scan": 0, "scan_meta": {}, "error": "",
}


def safe_int(v, default=0):
    try: return int(v or 0)
    except (TypeError, ValueError, OverflowError): return default


def safe_float(v, default=0.0):
    try: return float(v)
    except (TypeError, ValueError, OverflowError): return default


def direction_of(v):
    v = str(v or "").strip().upper()
    return v if v in ("UP", "DOWN") else ""


def get_feed_status():
    if feed is None: return {}
    try:
        x = feed.status()
        return x if isinstance(x, dict) else {}
    except Exception as exc:
        return {"connection": "ERROR", "error": str(exc)}


def update_feed_state():
    info = get_feed_status()
    connection = str(info.get("connection", "")).upper()
    connected = info.get("connected", connection == "CONNECTED")
    assets = info.get("assets") or []
    if not isinstance(assets, list): assets = []
    with state_lock:
        if connected is True or str(connected).upper() in ("TRUE", "1", "CONNECTED"):
            state["connection"] = "CONNECTED"
        elif connection in ("CONNECTING", "RECONNECTING", "STARTING", "ERROR"):
            state["connection"] = connection
        else: state["connection"] = "DISCONNECTED"
        if assets:
            state["assets"], state["pairs"] = list(assets), len(assets)
        state["ticks"] = safe_int(info.get("database_ticks", info.get("ticks", 0)))
        state["candles"] = safe_int(info.get("database_candles", info.get("candles", 0)))
        if info.get("error"): state["error"] = str(info["error"])


def normalize_result(item):
    if not isinstance(item, dict): return None
    x = dict(item)
    direction = (direction_of(item.get("signal")) or direction_of(item.get("direction"))
                 or direction_of(item.get("type")) or direction_of(item.get("action")))
    x["pair"] = item.get("pair") or item.get("asset") or item.get("symbol") or "UNKNOWN"
    x["direction"] = direction or "WAIT"
    x["bias"] = direction_of(item.get("bias")) or direction_of(item.get("preview"))
    x["confidence"] = safe_float(item.get("confidence", item.get("score", 0)))
    x["agreement"] = safe_float(item.get("agreement", item.get("consensus", 0)))
    x["status"] = str(item.get("status", "WAIT")).upper()
    return x


def start_feed():
    global feed, store
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    while True:
        try:
            with state_lock:
                state["connection"], state["error"] = "STARTING", ""
            store = candle_store.CandleStore(path=DB_PATH)
            feed = candle_store.MultiFeed(assets=None, periods=[PERIOD], store=store,
                wait_instruments=75, verbose=True, retry_seconds=12)
            print("MULTIFEED SUPERVISOR STARTED", flush=True)
            while True:
                update_feed_state()
                time.sleep(3)
        except Exception as exc:
            print("FEED INITIALIZATION ERROR:", traceback.format_exc(), flush=True)
            with state_lock:
                state["connection"], state["error"] = "ERROR", str(exc)
            time.sleep(12)


def run_scan():
    if not scan_lock.acquire(blocking=False): return False
    try:
        with state_lock:
            state["busy"], state["error"] = True, ""
        update_feed_state()
        current_feed = feed
        if current_feed is None:
            with state_lock: state["error"] = "Feed is not initialized yet"
            return False
        info = get_feed_status()
        assets = info.get("assets") or []
        if not assets:
            with state_lock:
                state["error"] = "No OTC pairs available; feed is reconnecting or waiting for instruments."
                state.update({"results": [], "signals": [], "previews": [],
                              "signal_count": 0, "preview_count": 0})
            return False
        report = scanner.scan_all(assets=assets, feed=current_feed, engine="hybrid",
            top=300, include_neutral=True, period=PERIOD)
        raw = report.get("results", []) if isinstance(report, dict) else report
        results, signals, previews = [], [], []
        for item in raw if isinstance(raw, list) else []:
            x = normalize_result(item)
            if x is None: continue
            results.append(x)
            if x["direction"] in ("UP", "DOWN") and x["status"] == "CONFIRMED":
                signals.append(x)
            elif x["direction"] in ("UP", "DOWN") and x["status"] == "PREVIEW":
                previews.append(x)
        meta = report.get("scan_meta", {}) if isinstance(report, dict) else {}
        with state_lock:
            state.update({
                "results": results, "signals": signals, "previews": previews,
                "signal_count": len(signals), "preview_count": len(previews),
                "ready": safe_int(report.get("ready", 0)),
                "waiting": safe_int(report.get("waiting", 0)),
                "scan_meta": meta if isinstance(meta, dict) else {},
                "last_scan": time.time(),
            })
            # Keep history for confirmed signals only.
            for x in signals:
                history.appendleft({"time": time.strftime("%H:%M:%S"),
                    "pair": x["pair"], "direction": x["direction"],
                    "confidence": x["confidence"], "agreement": x["agreement"]})
        print("SCAN COMPLETE:", len(assets), "pairs;",
              "confirmed=", len(signals), "preview=", len(previews),
              "ready=", report.get("ready", 0), "waiting=", report.get("waiting", 0),
              flush=True)
        return True
    except Exception as exc:
        print("SCAN ERROR:", traceback.format_exc(), flush=True)
        with state_lock: state["error"] = str(exc)
        return False
    finally:
        with state_lock: state["busy"] = False
        scan_lock.release()


def scanner_worker():
    while True:
        try:
            if feed is not None: run_scan()
        except Exception: print("SCANNER WORKER ERROR:", traceback.format_exc(), flush=True)
        time.sleep(SCAN_INTERVAL)


def get_state():
    update_feed_state()
    with state_lock:
        x = dict(state)
        for key in ("assets", "results", "signals", "previews"):
            x[key] = list(state[key])
        x["scan_meta"] = dict(state["scan_meta"])
        x["history"] = list(history)
        return x


HTML = r"""<!doctype html><html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#080d18"><title>QUOTEX 100 AI ULTRA</title>
<style>
:root{color-scheme:dark}*{box-sizing:border-box}body{margin:0;background:#080d18;color:#f1f5f9;font-family:Arial,sans-serif}
header{text-align:center;padding:18px 12px;background:#101a2c;border-bottom:1px solid #26354c}
h1{font-size:22px;color:#38bdf8;margin:0}.sub{font-size:11px;color:#94a3b8;margin-top:7px}
.container{max-width:900px;margin:auto;padding:12px}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}
.card{background:#111c2e;border:1px solid #26354c;border-radius:12px;padding:13px;min-width:0}
.label{font-size:10px;color:#94a3b8;letter-spacing:.5px}.value{font-size:20px;font-weight:bold;margin-top:7px;overflow-wrap:anywhere}
.signal{margin-top:13px;min-height:190px;border-radius:16px;background:#101a2c;border:1px solid #26354c;display:flex;flex-direction:column;align-items:center;justify-content:center;padding:15px;text-align:center}
.signal-title{font-size:12px;color:#94a3b8}.signal-value{font-size:58px;font-weight:900;margin:10px 0}
.up{color:#22c55e}.down{color:#fb7185}.wait{color:#facc15}.preview{color:#38bdf8}
.small{font-size:11px;color:#94a3b8;margin-top:6px;overflow-wrap:anywhere}
button{width:100%;border:0;border-radius:12px;padding:17px;margin-top:12px;background:#0284c7;color:white;font-size:18px;font-weight:bold}
button:disabled{opacity:.55}.section{margin-top:13px}h3{font-size:14px;color:#38bdf8;margin:0 0 10px}
.table-wrap{overflow-x:auto}table{width:100%;border-collapse:collapse;font-size:12px;min-width:360px}
td,th{padding:10px 6px;text-align:left;border-bottom:1px solid #26354c;white-space:nowrap}th{color:#94a3b8}
.error{color:#fb7185;font-size:12px;margin-top:8px;line-height:1.5}.notice{margin-top:13px;padding:12px;background:#172338;border-radius:10px;color:#cbd5e1;font-size:11px;line-height:1.6;text-align:center}
.statusline{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap}
@media(max-width:380px){h1{font-size:19px}.value{font-size:17px}.signal-value{font-size:50px}.container{padding:9px}}
</style></head><body><header><h1>QUOTEX 100 AI ULTRA</h1>
<div class="sub">30 SCANNER + 70 CONFIRMATION • OTC M1</div></header><main class="container">
<div class="grid">
<div class="card"><div class="label">FEED CONNECTION</div><div class="value" id="connection">STARTING</div></div>
<div class="card"><div class="label">OTC PAIRS</div><div class="value" id="pairs">0</div></div>
<div class="card"><div class="label">LIVE TICKS SAVED</div><div class="value" id="ticks">0</div></div>
<div class="card"><div class="label">CANDLES SAVED</div><div class="value" id="candles">0</div></div>
<div class="card"><div class="label">30 SCANNER SENSORS</div><div class="value">30</div></div>
<div class="card"><div class="label">70 CONFIRMATION VOTES</div><div class="value">70</div></div></div>
<section class="signal"><div class="signal-title" id="signalTitle">LATEST SIGNAL</div>
<div class="signal-value wait" id="signal">WAIT</div><div id="pair">Loading saved market candles...</div>
<div class="small" id="confidence">Confidence score: --</div><div class="small" id="agreement">Agreement: --</div>
<div class="small" id="scanTime">Last scan: --</div></section>
<button id="startButton" onclick="startScan()">⭐ START / GENERATE SIGNAL</button>
<div class="small statusline"><span id="buttonStatus">Automatic scan runs every few seconds.</span><span id="readyStatus">Ready: --</span></div>
<div class="error" id="error"></div>
<section class="section card"><h3>LIVE SCAN RESULTS</h3><div class="table-wrap"><table>
<thead><tr><th>PAIR</th><th>DIRECTION</th><th>STATUS</th><th>SCORE</th><th>CANDLES</th></tr></thead>
<tbody id="results"><tr><td colspan="5">Waiting for scan...</td></tr></tbody></table></div></section>
<section class="section card"><h3>CONFIRMED SIGNAL HISTORY</h3><div class="table-wrap"><table>
<thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>SCORE</th></tr></thead>
<tbody id="history"><tr><td colspan="4">No confirmed signals yet</td></tr></tbody></table></div></section>
<div class="notice">M1 OTC • 30 SCANNER + 70 CONFIRMATION VOTES<br>
3–7 CLOSED CANDLES: PREVIEW ONLY • 8+ CANDLES: CONFIRMATION FILTER<br>
SIGNAL ONLY • NO AUTO TRADING • TECHNICAL SCORE IS NOT A WIN PROBABILITY.</div>
</main><script>
let scanning=false;
function esc(v){return String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));}
function pct(v){let n=Number(v||0);if(n<=1)n*=100;return n.toFixed(1)+"%";}
function renderRows(items){if(!items.length)return '<tr><td colspan="5">No results yet</td></tr>';
return items.slice(0,62).map(x=>{let d=x.direction==="WAIT"?(x.bias||"WAIT"):x.direction;
let cls=d==="UP"?"up":d==="DOWN"?"down":"wait";let st=x.status||"WAIT";
return `<tr><td>${esc(x.pair)}</td><td class="${cls}">${esc(d)}</td><td>${esc(st)}</td><td>${pct(x.confidence)}</td><td>${esc(x.candles??"--")}</td></tr>`}).join("");}
function renderHistory(items){if(!items.length)return '<tr><td colspan="4">No confirmed signals yet</td></tr>';
return items.slice(0,30).map(x=>`<tr><td>${esc(x.time)}</td><td>${esc(x.pair)}</td><td class="${x.direction==="UP"?"up":"down"}">${esc(x.direction)}</td><td>${pct(x.confidence)}</td></tr>`).join("");}
async function refresh(){try{let r=await fetch("/api/state",{cache:"no-store"});if(!r.ok)throw Error("HTTP "+r.status);
let d=await r.json();document.getElementById("connection").textContent=d.connection||"UNKNOWN";
document.getElementById("pairs").textContent=d.pairs||0;document.getElementById("ticks").textContent=d.ticks||0;
document.getElementById("candles").textContent=d.candles||0;
document.getElementById("readyStatus").textContent=`Confirmed-ready: ${d.ready??"--"} • Preview: ${d.preview_count??"--"} • Waiting: ${d.waiting??"--"}`;
let confirmed=d.signals||[], previews=d.previews||[], el=document.getElementById("signal"), latest=confirmed[0]||previews[0]||null;
if(latest){let isPreview=latest.status==="PREVIEW", dir=latest.direction;el.textContent=dir;
el.className="signal-value "+(isPreview?"preview":dir==="UP"?"up":"down");
document.getElementById("signalTitle").textContent=isPreview?"PREVIEW — NOT CONFIRMED":"LATEST CONFIRMED SIGNAL";
document.getElementById("pair").textContent=latest.pair||"";
document.getElementById("confidence").textContent=(isPreview?"Preliminary score: ":"Confidence score: ")+pct(latest.confidence);
document.getElementById("agreement").textContent="Technical agreement: "+pct(latest.agreement);
}else{el.textContent="WAIT";el.className="signal-value wait";document.getElementById("signalTitle").textContent="NO CLEAR DIRECTION";
document.getElementById("pair").textContent="Not enough data or no directional bias";document.getElementById("confidence").textContent="Score: --";document.getElementById("agreement").textContent="Agreement: --";}
document.getElementById("scanTime").textContent=d.last_scan?"Last scan: "+new Date(d.last_scan*1000).toLocaleTimeString():"Last scan: --";
document.getElementById("results").innerHTML=renderRows(d.results||[]);document.getElementById("history").innerHTML=renderHistory(d.history||[]);
document.getElementById("error").textContent=d.error||"";
document.getElementById("buttonStatus").textContent=d.busy?"Analyzing...":"Scanner active • auto refresh";
}catch(e){document.getElementById("connection").textContent="OFFLINE";document.getElementById("error").textContent="API error: "+e.message;}}
async function startScan(){if(scanning)return;scanning=true;let b=document.getElementById("startButton");b.disabled=true;b.textContent="SCANNING...";
document.getElementById("buttonStatus").textContent="Scanning stored M1 OTC candles...";
try{let r=await fetch("/api/scan",{method:"POST",cache:"no-store"});let d=await r.json();if(!d.ok)document.getElementById("error").textContent=d.state?.error||"Scan did not complete.";await refresh();}
catch(e){document.getElementById("error").textContent="Scan request failed: "+e.message;}
finally{scanning=false;b.disabled=false;b.textContent="⭐ START / GENERATE SIGNAL";}}
setInterval(refresh,2000);refresh();
</script></body></html>"""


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
        elif path == "/api/state": self.send_json(get_state())
        elif path == "/api/health": self.send_json({"ok": True, "service": ENGINE_NAME, "timeframe": "M1"})
        elif path == "/api/catalog":
            x = get_state(); self.send_json({"assets": x["assets"], "pairs": x["pairs"]})
        elif path == "/api/journal": self.send_json({"history": get_state()["history"]})
        else: self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        if urlparse(self.path).path in ("/api/scan", "/api/analyze"):
            ok = run_scan(); self.send_json({"ok": ok, "state": get_state()})
        else: self.send_json({"error": "Not found"}, 404)

    def log_message(self, fmt, *args): print("HTTP:", fmt % args, flush=True)


def main():
    print("="*55, flush=True)
    print("QUOTEX 100 AI ULTRA STARTING", flush=True)
    print("ENGINE:", ENGINE_NAME, "| M1 | PORT:", PORT, flush=True)
    print("SIGNAL ONLY — NO AUTO TRADING", flush=True)
    threading.Thread(target=start_feed, daemon=True, name="MarketQX-Feed").start()
    threading.Thread(target=scanner_worker, daemon=True, name="Signal-Scanner").start()
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    server.daemon_threads = True
    print("DASHBOARD STARTED ON PORT", PORT, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()