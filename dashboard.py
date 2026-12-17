#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - DUAL OTC M1 DASHBOARD
USD/BDT OTC + AUDCHF OTC
30 Scanner + 70 Confirmation

Signal only. No auto trading.
"""

import os
import json
import time
import threading
import traceback
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from candle_store import CandleStore, MultiFeed
import scan as scanner


HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "10000"))
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 12

REQUESTED = {
    "USDBDT": "USD/BDT OTC",
    "AUDCHF": "AUD/CHF OTC",
}

lock = threading.RLock()
stop_event = threading.Event()

feed = None
store = None

state = {
    "running": True,
    "busy": False,
    "connection": "STARTING",
    "timeframe": "M1",
    "engine": "30 SCANNER + 70 CONFIRMATION",
    "sensor_count": 100,
    "scanner_count": 30,
    "confirmation_count": 70,
    "pairs": 0,
    "assets": [],
    "pair_status": {},
    "ticks": 0,
    "candles": 0,
    "scanned": 0,
    "signal": None,
    "results": [],
    "history": [],
    "last_scan": None,
    "last_error": "",
    "message": "Starting MarketQX feed",
}


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def normalize(value):
    return "".join(
        c for c in str(value).upper()
        if c.isalnum()
    )


def find_pairs(assets):
    found = {}

    for asset in assets or []:
        symbol = normalize(asset)

        if not symbol.endswith("OTC"):
            continue

        for prefix in REQUESTED:
            if symbol.startswith(prefix):
                found[prefix] = str(asset)

    return found


def get_status():
    global feed

    with lock:
        current = feed

    if current is None:
        return {}

    try:
        return current.status()
    except Exception as exc:
        with lock:
            state["last_error"] = str(exc)
        return {}


def update_status():
    status = get_status()

    assets = status.get("assets", [])
    found = find_pairs(assets)

    pair_status = {}

    for prefix, label in REQUESTED.items():
        pair_status[label] = {
            "asset": found.get(prefix),
            "connected": prefix in found,
            "signal": "WAIT",
            "confidence": 0,
        }

    with lock:
        state["connection"] = status.get(
            "connection", "RECONNECTING"
        )
        state["assets"] = list(found.values())
        state["pairs"] = len(found)
        state["pair_status"] = pair_status
        state["ticks"] = status.get("database_ticks", 0)
        state["candles"] = status.get("database_candles", 0)

        if len(found) == 2:
            state["message"] = "Both requested OTC pairs found"
        elif len(found) == 1:
            missing = [
                label for prefix, label in REQUESTED.items()
                if prefix not in found
            ]
            state["message"] = "Waiting for " + ", ".join(missing)
        else:
            state["message"] = "Waiting for requested OTC pairs"


def feed_worker():
    global feed, store

    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

    try:
        store = CandleStore(DB_PATH)

        # MultiFeed starts its supervisor thread in __init__.
        # Do not call .run().
        new_feed = MultiFeed(
            assets=None,
            periods=[PERIOD],
            store=store,
            wait_instruments=75,
            verbose=True,
            retry_seconds=FEED_RETRY,
        )

        with lock:
            feed = new_feed

        while not stop_event.wait(2):
            update_status()

    except Exception as exc:
        with lock:
            state["connection"] = "ERROR"
            state["last_error"] = (
                str(exc) + "\n" + traceback.format_exc()
            )
            state["message"] = "Feed worker error"

        print("FEED WORKER ERROR:", repr(exc), flush=True)


def report_rows(report):
    if isinstance(report, list):
        return report

    if isinstance(report, dict):
        for key in ("results", "signals", "data", "items"):
            value = report.get(key)
            if isinstance(value, list):
                return value

    return []


def get_direction(item):
    if not isinstance(item, dict):
        return "WAIT"

    value = str(
        item.get("direction")
        or item.get("signal")
        or item.get("side")
        or item.get("type")
        or "WAIT"
    ).upper()

    if "UP" in value or "CALL" in value:
        return "UP"

    if "DOWN" in value or "PUT" in value:
        return "DOWN"

    return "WAIT"


def get_confidence(item):
    if not isinstance(item, dict):
        return 0

    try:
        value = float(
            item.get("confidence", item.get("score", 0))
        )
        if 0 <= value <= 1:
            value *= 100
        return round(max(0, min(100, value)), 1)
    except (TypeError, ValueError):
        return 0


def match_results(report, found):
    raw_rows = report_rows(report)
    indexed = {}

    for item in raw_rows:
        if not isinstance(item, dict):
            continue

        symbol = normalize(
            item.get("asset")
            or item.get("symbol")
            or item.get("pair")
            or ""
        )

        if symbol:
            indexed[symbol] = item

    output = []

    for prefix, label in REQUESTED.items():
        asset = found.get(prefix)

        if not asset:
            output.append({
                "pair": label,
                "asset": None,
                "signal": "WAIT",
                "confidence": 0,
                "status": "PAIR NOT FOUND",
            })
            continue

        item = indexed.get(normalize(asset))

        if item is None:
            for key, value in indexed.items():
                if key.startswith(prefix):
                    item = value
                    break

        if item is None:
            output.append({
                "pair": label,
                "asset": asset,
                "signal": "WAIT",
                "confidence": 0,
                "status": "NO SCAN RESULT",
            })
            continue

        output.append({
            "pair": label,
            "asset": asset,
            "signal": get_direction(item),
            "confidence": get_confidence(item),
            "status": str(item.get("status", "PREVIEW")).upper(),
        })

    return output


def run_scan():
    global feed

    with lock:
        if state["busy"] or not state["running"]:
            return
        current_feed = feed
        state["busy"] = True

    try:
        if current_feed is None:
            raise RuntimeError("Feed is not initialized")

        status = current_feed.status()
        found = find_pairs(status.get("assets", []))

        if not found:
            with lock:
                state["results"] = []
                state["signal"] = None
                state["message"] = "No requested OTC pair available"
            return

        selected = list(found.values())

        report = scanner.scan_all(
            assets=selected,
            feed=current_feed,
            engine="hybrid",
            top=len(selected),
            include_neutral=True,
            period=PERIOD,
        )

        results = match_results(report, found)

        actionable = [
            row for row in results
            if row["signal"] in ("UP", "DOWN")
        ]

        main_signal = actionable[0] if actionable else None

        with lock:
            state["results"] = results
            state["signal"] = main_signal
            state["scanned"] += len(selected)
            state["last_scan"] = now()

            for row in results:
                label = row["pair"]

                if label in state["pair_status"]:
                    state["pair_status"][label].update({
                        "signal": row["signal"],
                        "confidence": row["confidence"],
                    })

                if row["signal"] in ("UP", "DOWN"):
                    state["history"].insert(0, {
                        **row,
                        "time": now(),
                    })

            state["history"] = state["history"][:100]

            state["message"] = (
                main_signal["pair"] + " " + main_signal["signal"]
                if main_signal else "Waiting for valid direction"
            )

    except Exception as exc:
        with lock:
            state["last_error"] = (
                str(exc) + "\n" + traceback.format_exc()
            )
            state["message"] = "Scanner error"

        print("SCAN ERROR:", repr(exc), flush=True)

    finally:
        with lock:
            state["busy"] = False


def scan_worker():
    while not stop_event.is_set():
        if state["running"]:
            run_scan()
        stop_event.wait(SCAN_INTERVAL)


HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT ULTRA</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;background:#080e1b;color:#f5f7ff;
 font-family:Arial,sans-serif
}
header{
 background:#121d32;text-align:center;padding:20px;
 border-bottom:1px solid #293b59
}
h1{margin:0;color:#58caff;font-size:26px}
.sub{font-size:12px;color:#a7b8d1;margin-top:8px}
main{max-width:850px;margin:auto;padding:13px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.card{
 background:#121d32;border:1px solid #2a3b59;
 border-radius:13px;padding:15px;margin-bottom:12px
}
.muted{font-size:12px;color:#9cacc5}
.value{font-size:23px;font-weight:bold;margin-top:7px}
.signal{
 text-align:center;font-size:54px;font-weight:900;
 padding:20px;margin-top:10px;border-radius:12px;
 background:#091426;color:#ffc75c
}
.up{color:#21e59a}
.down{color:#ff6378}
.wait{color:#ffc75c}
.buttons{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
button{
 border:0;border-radius:10px;padding:15px 5px;
 background:#138bd8;color:white;font-size:15px;font-weight:bold
}
.scan{background:#7258d8}
.stop{background:#bd4054}
table{width:100%;border-collapse:collapse;font-size:12px}
td,th{padding:10px 5px;text-align:left;border-bottom:1px solid #2a3b59}
footer{text-align:center;color:#91a0b8;font-size:11px;padding:20px}
@media(max-width:420px){.signal{font-size:45px}.value{font-size:19px}}
</style>
</head>
<body>
<header>
<h1>QX QUANT ULTRA</h1>
<div class="sub">USD/BDT OTC + AUD/CHF OTC · M1 · 30+70 ENGINE</div>
</header>
<main>

<div class="grid">
 <div class="card"><div class="muted">FEED</div><div class="value" id="connection">STARTING</div></div>
 <div class="card"><div class="muted">REQUESTED PAIRS</div><div class="value" id="pairs">0 / 2</div></div>
 <div class="card"><div class="muted">DATABASE TICKS</div><div class="value" id="ticks">0</div></div>
 <div class="card"><div class="muted">DATABASE CANDLES</div><div class="value" id="candles">0</div></div>
</div>

<div class="card">
 <div class="muted">MAIN M1 SIGNAL</div>
 <div class="signal wait" id="signal">WAIT</div>
 <div style="text-align:center;margin-top:10px" id="pair">Waiting for scan</div>
 <div style="text-align:center;margin-top:8px">Confidence: <b id="confidence">0%</b></div>
</div>

<div class="buttons">
 <button onclick="action('start')">⭐ START</button>
 <button class="scan" onclick="action('scan')">SCAN NOW</button>
 <button class="stop" onclick="action('stop')">STOP</button>
</div>

<div class="card" style="margin-top:13px">
 <b>PAIR SIGNALS</b>
 <div id="results"></div>
</div>

<div class="grid">
 <div class="card"><div class="muted">SCANNER</div><div class="value">30 AI</div></div>
 <div class="card"><div class="muted">CONFIRMATION</div><div class="value">70 AI</div></div>
</div>

<div class="card">
 <b>HISTORY</b>
 <div id="history"></div>
</div>

<div class="card">
 <b>STATUS</b>
 <p id="message">Starting</p>
 <small id="lastscan"></small>
 <pre id="error" style="white-space:pre-wrap;color:#ff7184"></pre>
</div>

</main>
<footer>
SIGNAL ONLY · NO AUTO TRADING<br>
Confidence is not a guarantee.
</footer>

<script>
function cls(s){
 return s==="UP"?"up":s==="DOWN"?"down":"wait";
}
async function action(name){
 try{
  await fetch("/api/"+name,{method:"POST"});
  refresh();
 }catch(e){}
}
async function refresh(){
 try{
  const response=await fetch("/api/state");
  const s=await response.json();

  document.getElementById("connection").textContent=s.connection;
  document.getElementById("pairs").textContent=s.pairs+" / 2";
  document.getElementById("ticks").textContent=s.ticks;
  document.getElementById("candles").textContent=s.candles;

  const sig=s.signal;
  const el=document.getElementById("signal");
  el.textContent=sig?sig.signal:"WAIT";
  el.className="signal "+cls(sig?sig.signal:"WAIT");

  document.getElementById("pair").textContent=
   sig?sig.pair+" · "+sig.asset:"Waiting for valid signal";

  document.getElementById("confidence").textContent=
   sig?sig.confidence+"%":"0%";

  let html="<table><tr><th>PAIR</th><th>STATUS</th><th>SIGNAL</th><th>CONF.</th></tr>";
  (s.results||[]).forEach(x=>{
   html+="<tr><td>"+x.pair+"</td><td>"+x.status+"</td><td class='"+cls(x.signal)+"'>"+x.signal+"</td><td>"+x.confidence+"%</td></tr>";
  });
  html+="</table>";
  document.getElementById("results").innerHTML=html;

  let history="<table><tr><th>TIME</th><th>PAIR</th><th>SIGNAL</th><th>CONF.</th></tr>";
  (s.history||[]).slice(0,15).forEach(x=>{
   history+="<tr><td>"+x.time+"</td><td>"+x.pair+"</td><td class='"+cls(x.signal)+"'>"+x.signal+"</td><td>"+x.confidence+"%</td></tr>";
  });
  history+="</table>";
  document.getElementById("history").innerHTML=history;

  document.getElementById("message").textContent=s.message;
  document.getElementById("lastscan").textContent="Last scan: "+(s.last_scan||"Not scanned");
  document.getElementById("error").textContent=s.last_error||"";
 }catch(e){}
}
setInterval(refresh,2000);
refresh();
</script>
</body>
</html>
"""


def snapshot():
    with lock:
        result = dict(state)
        result["history"] = list(state["history"])
        return result


class Handler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200):
        raw = json.dumps(data, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        path = urlparse(self.path).path

        if path in ("/", "/index.html"):
            raw = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return

        if path == "/api/state":
            self.send_json(snapshot())
            return

        if path == "/api/health":
            s = snapshot()
            self.send_json({
                "running": s["running"],
                "connection": s["connection"],
                "timeframe": "M1",
                "engine": s["engine"],
                "pairs": s["assets"],
                "pair_count": s["pairs"],
                "ticks": s["ticks"],
                "candles": s["candles"],
                "last_error": s["last_error"],
            })
            return

        self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/start":
            with lock:
                state["running"] = True

            threading.Thread(target=run_scan, daemon=True).start()
            self.send_json({"ok": True, "running": True})
            return

        if path == "/api/scan":
            threading.Thread(target=run_scan, daemon=True).start()
            self.send_json({"ok": True, "message": "Scan requested"})
            return

        if path == "/api/stop":
            with lock:
                state["running"] = False

            self.send_json({"ok": True, "running": False})
            return

        self.send_json({"error": "Not found"}, 404)

    def log_message(self, fmt, *args):
        pass


def main():
    print("QX QUANT DUAL OTC STARTING", flush=True)

    threading.Thread(
        target=feed_worker,
        daemon=True,
        name="feed-worker"
    ).start()

    threading.Thread(
        target=scan_worker,
        daemon=True,
        name="scan-worker"
    ).start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)

    print("DASHBOARD LISTENING ON", PORT, flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        if feed:
            feed.close()
        if store:
            store.close()
        server.server_close()


if __name__ == "__main__":
    main()