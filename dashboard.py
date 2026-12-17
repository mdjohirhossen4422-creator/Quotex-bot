#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - DUAL OTC M1 SIGNAL DASHBOARD
USD/BDT OTC + AUD/CHF OTC
30 Scanner + 70 Confirmation

Signal only.
No broker login.
No auto trading.
"""

import os
import json
import time
import threading
import traceback
from datetime import datetime, timezone
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from candle_store import CandleStore, MultiFeed
import scan as scanner


# ================= CONFIG =================

HOST = "0.0.0.0"
PORT = int(os.getenv("PORT", "10000"))

PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 12

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

REQUESTED = {
    "USDBDT": "USD/BDT OTC",
    "AUDCHF": "AUD/CHF OTC",
}

# ==========================================


lock = threading.RLock()
stop_event = threading.Event()

feed = None
store = None

state = {
    "running": True,
    "busy": False,
    "connection": "STARTING",
    "engine": "30 SCANNER + 70 CONFIRMATION",
    "timeframe": "M1",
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
    "signals": [],
    "results": [],
    "history": deque(maxlen=100),

    "last_scan": None,
    "last_error": "",
    "message": "Waiting for OTC feed",
}


# ================= HELPERS =================

def now_text():
    return datetime.now(timezone.utc).astimezone().strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def normalize_symbol(value):
    return "".join(
        char for char in str(value).upper()
        if char.isalnum()
    )


def get_feed_assets(current_feed):
    """
    Read the instrument list exposed by MultiFeed.
    """
    if current_feed is None:
        return []

    candidates = [
        getattr(current_feed, "assets", None),
        getattr(current_feed, "instruments", None),
        getattr(current_feed, "symbols", None),
    ]

    for candidate in candidates:
        if isinstance(candidate, dict):
            return list(candidate.keys())

        if isinstance(candidate, (list, tuple, set)):
            return list(candidate)

    if store is not None:
        for name in ("assets", "instruments", "symbols"):
            value = getattr(store, name, None)

            if isinstance(value, dict):
                return list(value.keys())

            if isinstance(value, (list, tuple, set)):
                return list(value)

    return []


def find_requested_otc(assets):
    found = {}

    for asset in assets or []:
        normalized = normalize_symbol(asset)

        if not normalized.endswith("OTC"):
            continue

        for prefix in REQUESTED:
            if normalized.startswith(prefix):
                found[prefix] = str(asset)

    return found


def safe_number(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def get_count(obj, names):
    for name in names:
        value = getattr(obj, name, None)

        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                pass

    return 0


def update_status():
    global feed

    with lock:
        current_feed = feed

    if current_feed is None:
        return

    assets = get_feed_assets(current_feed)
    found = find_requested_otc(assets)

    pair_status = {}

    for prefix, label in REQUESTED.items():
        pair_status[label] = {
            "asset": found.get(prefix),
            "connected": prefix in found,
            "signal": "WAIT",
            "confidence": 0,
        }

    ticks = get_count(
        current_feed,
        ("ticks", "tick_count", "total_ticks")
    )

    candles = get_count(
        current_feed,
        ("candles", "candle_count", "total_candles")
    )

    with lock:
        state["assets"] = list(found.values())
        state["pairs"] = len(found)
        state["pair_status"] = pair_status
        state["ticks"] = ticks
        state["candles"] = candles

        if len(found) == 2:
            state["message"] = "Both requested OTC pairs found"
        elif len(found) == 1:
            missing = [
                label
                for prefix, label in REQUESTED.items()
                if prefix not in found
            ]
            state["message"] = (
                "Waiting for " + ", ".join(missing)
            )
        else:
            state["message"] = (
                "Requested OTC pairs not found in feed"
            )


# ================= SIGNAL PARSING =================

def extract_results(report):
    if isinstance(report, list):
        return report

    if isinstance(report, dict):
        for key in ("results", "signals", "data", "items"):
            value = report.get(key)

            if isinstance(value, list):
                return value

    return []


def result_asset(item):
    if not isinstance(item, dict):
        return ""

    return str(
        item.get("asset")
        or item.get("symbol")
        or item.get("pair")
        or ""
    )


def result_direction(item):
    if not isinstance(item, dict):
        return "WAIT"

    raw = str(
        item.get("direction")
        or item.get("signal")
        or item.get("side")
        or item.get("type")
        or "WAIT"
    ).upper()

    if "UP" in raw or "CALL" in raw:
        return "UP"

    if "DOWN" in raw or "PUT" in raw:
        return "DOWN"

    return "WAIT"


def result_confidence(item):
    if not isinstance(item, dict):
        return 0

    value = safe_number(
        item.get("confidence", item.get("score", 0))
    )

    if 0 <= value <= 1:
        value *= 100

    return round(max(0, min(100, value)), 1)


def process_report(report, selected):
    rows = extract_results(report)

    by_asset = {}

    for item in rows:
        if not isinstance(item, dict):
            continue

        asset = result_asset(item)

        if asset:
            by_asset[normalize_symbol(asset)] = item

    output = []

    for prefix, label in REQUESTED.items():
        asset = selected.get(prefix)

        if not asset:
            output.append({
                "pair": label,
                "asset": None,
                "signal": "WAIT",
                "confidence": 0,
                "status": "PAIR NOT FOUND",
            })
            continue

        item = by_asset.get(normalize_symbol(asset))

        if item is None:
            # Some scanners return one row per asset using
            # a slightly different symbol representation.
            for key, value in by_asset.items():
                if key.startswith(prefix):
                    item = value
                    break

        if item is None:
            output.append({
                "pair": label,
                "asset": asset,
                "signal": "WAIT",
                "confidence": 0,
                "status": "WAITING FOR SCAN RESULT",
            })
            continue

        direction = result_direction(item)

        output.append({
            "pair": label,
            "asset": asset,
            "signal": direction,
            "confidence": result_confidence(item),
            "status": str(
                item.get("status", "PREVIEW")
            ).upper(),
        })

    return output


# ================= SCANNER =================

def run_scan():
    global feed

    with lock:
        if state["busy"]:
            return

        current_feed = feed
        state["busy"] = True

    try:
        if current_feed is None:
            raise RuntimeError("Feed is not initialized")

        update_status()

        selected = find_requested_otc(
            get_feed_assets(current_feed)
        )

        if not selected:
            with lock:
                state["results"] = []
                state["signals"] = []
                state["signal"] = None
                state["message"] = (
                    "No requested OTC pair found"
                )
            return

        assets = list(selected.values())

        report = scanner.scan_all(
            assets=assets,
            feed=current_feed,
            engine="hybrid",
            top=len(assets),
            include_neutral=True,
            period=PERIOD,
        )

        results = process_report(report, selected)

        actionable = [
            item for item in results
            if item["signal"] in ("UP", "DOWN")
        ]

        main_signal = actionable[0] if actionable else None

        with lock:
            state["results"] = results
            state["signals"] = actionable
            state["signal"] = main_signal
            state["scanned"] += len(assets)
            state["last_scan"] = now_text()

            for item in results:
                label = item["pair"]

                if label in state["pair_status"]:
                    state["pair_status"][label].update({
                        "signal": item["signal"],
                        "confidence": item["confidence"],
                    })

                if item["signal"] in ("UP", "DOWN"):
                    state["history"].appendleft({
                        **item,
                        "time": now_text(),
                    })

            if main_signal:
                state["message"] = (
                    main_signal["pair"]
                    + " "
                    + main_signal["signal"]
                )
            else:
                state["message"] = (
                    "No confirmed direction yet"
                )

    except Exception as exc:
        with lock:
            state["last_error"] = (
                str(exc) + "\n" + traceback.format_exc()
            )
            state["message"] = "Scan error"

    finally:
        with lock:
            state["busy"] = False


def scanner_worker():
    while not stop_event.is_set():
        try:
            if state["running"]:
                run_scan()
        except Exception:
            pass

        stop_event.wait(SCAN_INTERVAL)


# ================= FEED =================

def feed_worker():
    global feed, store

    os.makedirs(
        os.path.dirname(DB_PATH) or ".",
        exist_ok=True
    )

    while not stop_event.is_set():
        try:
            with lock:
                state["connection"] = "CONNECTING"

            store = CandleStore(DB_PATH)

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

            new_feed.run()

        except Exception as exc:
            with lock:
                state["connection"] = "RECONNECTING"
                state["last_error"] = (
                    str(exc) + "\n" + traceback.format_exc()
                )

        stop_event.wait(FEED_RETRY)


# ================= API =================

def snapshot():
    with lock:
        result = dict(state)

        result["history"] = list(state["history"])
        result["time"] = now_text()

        return result


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT - Dual OTC</title>

<style>
*{box-sizing:border-box}
body{
 margin:0;
 background:#080d18;
 color:#f4f7ff;
 font-family:Arial,sans-serif;
}
header{
 padding:18px;
 text-align:center;
 background:#111a2d;
 border-bottom:1px solid #293650;
}
h1{margin:0;color:#58c7ff;font-size:25px}
.sub{color:#9aabc5;font-size:12px;margin-top:7px}
.container{max-width:950px;margin:auto;padding:14px}
.grid{
 display:grid;
 grid-template-columns:repeat(2,minmax(0,1fr));
 gap:10px;
}
.card{
 background:#121c30;
 border:1px solid #293956;
 border-radius:13px;
 padding:14px;
 margin-bottom:12px;
}
.metric{font-size:12px;color:#9aabc5}
.value{font-size:22px;font-weight:bold;margin-top:7px}
.pair{font-size:17px;font-weight:bold}
.signal{
 font-size:48px;
 font-weight:900;
 text-align:center;
 padding:20px 5px;
 border-radius:12px;
 background:#0b1425;
 margin-top:12px;
}
.up{color:#28e69a}
.down{color:#ff596e}
.wait{color:#ffc65a}
button{
 border:0;
 border-radius:10px;
 padding:15px;
 font-size:16px;
 font-weight:bold;
 cursor:pointer;
 color:white;
 background:#168bdb;
}
.buttons{
 display:grid;
 grid-template-columns:repeat(3,1fr);
 gap:9px;
}
.stop{background:#bd4054}
.scan{background:#7558d8}
table{width:100%;border-collapse:collapse;font-size:13px}
td,th{
 padding:11px 6px;
 border-bottom:1px solid #293650;
 text-align:left;
}
small{color:#98abc8}
footer{
 text-align:center;
 color:#8294af;
 font-size:11px;
 padding:20px;
}
@media(max-width:500px){
 .grid{grid-template-columns:repeat(2,minmax(0,1fr))}
 .value{font-size:19px}
 .signal{font-size:42px}
 button{padding:13px 5px;font-size:14px}
}
</style>
</head>

<body>
<header>
 <h1>QX QUANT ULTRA</h1>
 <div class="sub">
 USD/BDT OTC + AUD/CHF OTC · M1 · 30 SCANNER + 70 CONFIRMATION
 </div>
</header>

<div class="container">

 <div class="grid">
  <div class="card">
   <div class="metric">FEED CONNECTION</div>
   <div class="value" id="connection">STARTING</div>
  </div>
  <div class="card">
   <div class="metric">CONNECTED REQUESTED PAIRS</div>
   <div class="value" id="pairs">0 / 2</div>
  </div>
  <div class="card">
   <div class="metric">LIVE TICKS</div>
   <div class="value" id="ticks">0</div>
  </div>
  <div class="card">
   <div class="metric">CANDLES</div>
   <div class="value" id="candles">0</div>
  </div>
 </div>

 <div class="card">
  <div class="metric">MAIN SIGNAL · M1</div>
  <div class="signal wait" id="mainSignal">WAIT</div>
  <div style="text-align:center;margin-top:10px" id="mainPair">
   Waiting for scan
  </div>
  <div style="text-align:center;margin-top:7px">
   Confidence: <b id="confidence">0%</b>
  </div>
 </div>

 <div class="buttons">
  <button onclick="action('start')">⭐ START</button>
  <button class="scan" onclick="action('scan')">SCAN NOW</button>
  <button class="stop" onclick="action('stop')">STOP</button>
 </div>

 <div class="card" style="margin-top:13px">
  <b>PAIR SIGNALS</b>
  <div id="pairRows"></div>
 </div>

 <div class="grid">
  <div class="card">
   <div class="metric">SCANNER ENGINE</div>
   <div class="value">30 AI</div>
  </div>
  <div class="card">
   <div class="metric">CONFIRMATION ENGINE</div>
   <div class="value">70 AI</div>
  </div>
 </div>

 <div class="card">
  <b>RECENT SIGNAL HISTORY</b>
  <div id="history"></div>
 </div>

 <div class="card">
  <b>SYSTEM STATUS</b>
  <p id="message">Starting...</p>
  <small id="lastScan"></small>
  <p id="error" style="color:#ff7184;white-space:pre-wrap"></p>
 </div>

 <footer>
 SIGNAL ONLY · NO BROKER LOGIN · NO AUTO TRADING<br>
 Confidence is not a guarantee of trading results.
 </footer>
</div>

<script>
function cls(v){
 if(v==="UP")return "up";
 if(v==="DOWN")return "down";
 return "wait";
}

async function action(name){
 try{
  await fetch("/api/"+name,{method:"POST"});
  refresh();
 }catch(e){}
}

async function refresh(){
 try{
  const r=await fetch("/api/state");
  const s=await r.json();

  document.getElementById("connection").textContent=s.connection;
  document.getElementById("pairs").textContent=s.pairs+" / 2";
  document.getElementById("ticks").textContent=s.ticks;
  document.getElementById("candles").textContent=s.candles;

  const sig=s.signal;
  const main=document.getElementById("mainSignal");

  main.textContent=sig ? sig.signal : "WAIT";
  main.className="signal "+cls(sig ? sig.signal : "WAIT");

  document.getElementById("mainPair").textContent=
   sig ? sig.pair+" · "+sig.asset : "Waiting for scan";

  document.getElementById("confidence").textContent=
   sig ? sig.confidence+"%" : "0%";

  let rows="<table><tr><th>PAIR</th><th>STATUS</th><th>SIGNAL</th><th>CONF.</th></tr>";

  (s.results||[]).forEach(x=>{
   rows+="<tr><td>"+x.pair+"</td><td>"+x.status+
    "</td><td class='"+cls(x.signal)+"'>"+x.signal+
    "</td><td>"+x.confidence+"%</td></tr>";
  });

  rows+="</table>";
  document.getElementById("pairRows").innerHTML=rows;

  let hist="<table><tr><th>TIME</th><th>PAIR</th><th>SIGNAL</th><th>CONF.</th></tr>";

  (s.history||[]).slice(0,15).forEach(x=>{
   hist+="<tr><td>"+x.time+"</td><td>"+x.pair+
    "</td><td class='"+cls(x.signal)+"'>"+x.signal+
    "</td><td>"+x.confidence+"%</td></tr>";
  });

  hist+="</table>";
  document.getElementById("history").innerHTML=hist;

  document.getElementById("message").textContent=s.message;
  document.getElementById("lastScan").textContent=
   "Last scan: "+(s.last_scan||"Not scanned");

  document.getElementById("error").textContent=
   s.last_error||"";

 }catch(e){}
}

setInterval(refresh,2000);
refresh();
</script>
</body>
</html>
"""


# ================= HTTP SERVER =================

class Handler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200):
        raw = json.dumps(
            data,
            default=str
        ).encode("utf-8")

        self.send_response(status)
        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
        )
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        path = urlparse(self.path).path

        if path in ("/", "/index.html"):
            raw = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header(
                "Content-Type",
                "text/html; charset=utf-8"
            )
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
            })
            return

        self.send_json({"error": "Not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/start":
            with lock:
                state["running"] = True

            threading.Thread(
                target=run_scan,
                daemon=True
            ).start()

            self.send_json({"ok": True, "running": True})
            return

        if path == "/api/scan":
            threading.Thread(
                target=run_scan,
                daemon=True
            ).start()

            self.send_json({"ok": True, "message": "Scan requested"})
            return

        if path == "/api/stop":
            with lock:
                state["running"] = False

            self.send_json({"ok": True, "running": False})
            return

        self.send_json({"error": "Not found"}, 404)

    def log_message(self, format, *args):
        return


# ================= MAIN =================

def main():
    print("=" * 55)
    print("QX QUANT DUAL OTC DASHBOARD STARTED")
    print("USD/BDT OTC + AUDCHF OTC")
    print("30 Scanner + 70 Confirmation")
    print("M1 | SIGNAL ONLY | NO AUTO TRADING")
    print("PORT:", PORT)
    print("=" * 55)

    threading.Thread(
        target=feed_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=scanner_worker,
        daemon=True
    ).start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        Handler
    )

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()