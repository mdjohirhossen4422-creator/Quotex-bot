#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import logging
import threading

from flask import Flask, jsonify, render_template_string
from candle_store import CandleStore, MultiFeed
from scan import analyze_pair

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QXDashboard")

app = Flask(__name__)
store = CandleStore()
feed = None

lock = threading.RLock()
last_scan = 0

PAIRS = [
    {"id": "AUDCHF", "name": "AUDCHF Forex"},
    {"id": "AUDCHF_OTC", "name": "AUDCHF OTC"},
    {"id": "USDBDT_OTC", "name": "USD/BDT OTC"}
]

results = {
    p["id"]: {
        "name": p["name"],
        "signal": "WAIT",
        "confidence": 0,
        "candles": 0,
        "status": "WAIT",
        "message": "Waiting for live feed"
    }
    for p in PAIRS
}

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT SMART SIGNAL</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;padding:14px;background:#07111f;color:white;
 font-family:Arial,sans-serif
}
main{max-width:650px;margin:auto}
header,.panel,.card{
 background:#122840;border:1px solid #294763;
 border-radius:14px;padding:15px;margin-bottom:12px
}
header{text-align:center}
h1{font-size:23px;color:#35ceff;margin:5px}
.sub,.meta{font-size:12px;color:#afc5dc;line-height:1.7}
#connection{color:#ffd166;margin:10px}
#timer{font-size:42px;font-weight:900;color:#35ceff}
button{
 width:100%;padding:18px;border:0;border-radius:12px;
 background:#087df5;color:white;font-size:20px;
 font-weight:900;margin-top:12px
}
button:disabled{opacity:.5}
.card{background:#091b2d;margin:10px 0}
.pair{font-size:17px;font-weight:bold}
.signal{
 font-size:38px;font-weight:900;text-align:center;
 margin:12px
}
.UP{color:#00e6a0}
.DOWN{color:#ff6075}
.WAIT{color:#ffd166}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:9px}
.stat{background:#091b2d;padding:12px;border-radius:9px}
.stat span{display:block;color:#9fb5ce;font-size:11px}
.stat b{display:block;font-size:18px;margin-top:6px}
.warning{font-size:12px;color:#ffd166;line-height:1.7}
</style>
</head>
<body>
<main>
<header>
 <h1>QX QUANT SMART SIGNAL</h1>
 <div class="sub">M1 • LIVE TICK • TECHNICAL ANALYSIS</div>
 <div id="connection">CONNECTING...</div>
 <div class="sub">NEXT M1 CANDLE</div>
 <div id="timer">01:00</div>
</header>

<section class="panel">
 <h3>THREE PAIR SIGNALS</h3>
 <div id="pairs"></div>
 <button id="start" onclick="startScan()">
  ⭐ START / GENERATE
 </button>
 <p id="message" class="meta">
  Waiting for market feed.
 </p>
</section>

<section class="panel">
 <h3>LIVE FEED STATUS</h3>
 <div class="grid">
  <div class="stat">
   <span>Connection</span><b id="feed">WAIT</b>
  </div>
  <div class="stat">
   <span>Live ticks</span><b id="ticks">0</b>
  </div>
  <div class="stat">
   <span>Saved candles</span><b id="candles">0</b>
  </div>
  <div class="stat">
   <span>Last scan</span><b id="lastscan">—</b>
  </div>
 </div>
</section>

<section class="panel">
 <h3>IMPORTANT</h3>
 <p class="warning">
  Signal only. No automatic trading.
  OTC symbols are shown only when the feed supplies
  matching instruments. WAIT means there is not enough
  reliable data or the indicators disagree.
  Confidence is a technical score, not a win probability.
 </p>
</section>
</main>

<script>
const pairs = [
 ["AUDCHF","AUDCHF Forex"],
 ["AUDCHF_OTC","AUDCHF OTC"],
 ["USDBDT_OTC","USD/BDT OTC"]
];

function updateTimer(){
 const left = 60 - (Math.floor(Date.now()/1000)%60);
 document.getElementById("timer").textContent =
  "00:"+String(left).padStart(2,"0");
}

function draw(data){
 const root = document.getElementById("pairs");
 root.innerHTML = "";

 pairs.forEach(([id,name])=>{
  const p = (data.results||{})[id] || {};
  const signal = p.signal || "WAIT";

  const card = document.createElement("div");
  card.className = "card";

  const title = document.createElement("div");
  title.className = "pair";
  title.textContent = name;

  const direction = document.createElement("div");
  direction.className = "signal "+signal;
  direction.textContent = signal;

  const info = document.createElement("div");
  info.className = "meta";
  info.textContent =
   (p.message || "Waiting") +
   " | Candles: " + (p.candles || 0) +
   " | Score: " + (p.confidence || 0) + "%";

  card.append(title,direction,info);
  root.append(card);
 });

 document.getElementById("connection").textContent =
  data.connection || "UNKNOWN";
 document.getElementById("feed").textContent =
  data.connection || "WAIT";
 document.getElementById("ticks").textContent =
  data.ticks || 0;
 document.getElementById("candles").textContent =
  data.candles || 0;
 document.getElementById("lastscan").textContent =
  data.last_scan
   ? new Date(data.last_scan*1000).toLocaleTimeString()
   : "—";
}

async function refresh(){
 try{
  const response = await fetch("/api/state",{cache:"no-store"});
  const data = await response.json();
  draw(data);
 }catch(e){
  document.getElementById("connection").textContent =
   "DASHBOARD API ERROR";
 }
}

async function startScan(){
 const button = document.getElementById("start");
 const message = document.getElementById("message");

 button.disabled = true;
 button.textContent = "SCANNING...";

 try{
  const response = await fetch("/api/scan",{method:"POST"});
  const data = await response.json();

  message.textContent = data.message || "Scan completed";
  await refresh();
 }catch(e){
  message.textContent = "Scan error: "+e.message;
 }finally{
  button.disabled = false;
  button.textContent = "⭐ START / GENERATE";
 }
}

updateTimer();
refresh();
setInterval(updateTimer,1000);
setInterval(refresh,3000);
</script>
</body>
</html>
"""


def scan_one(pair):
    pair_id = pair["id"]
    name = pair["name"]

    actual = feed.matched.get(pair_id) if feed else None

    if not actual:
        return {
            "name": name,
            "signal": "WAIT",
            "status": "WAIT",
            "confidence": 0,
            "candles": 0,
            "message": "Instrument not found in feed"
        }

    rows = store.get_candles(
        actual,
        period=PERIOD,
        limit=120,
        completed_only=True
    )

    count = len(rows)

    if count < 60:
        return {
            "name": name,
            "signal": "WAIT",
            "status": "WAIT",
            "confidence": 0,
            "candles": count,
            "message": (
                "Collecting 60 completed M1 candles"
            )
        }

    result = analyze_pair(
        actual,
        store,
        period=PERIOD
    )

    return {
        "name": name,
        "signal": result.get("signal", "WAIT"),
        "status": result.get("status", "WAIT"),
        "confidence": result.get("confidence", 0),
        "candles": count,
        "message": result.get(
            "note", "Analysis complete"
        ),
        "rsi": result.get("rsi"),
        "adx": result.get("adx"),
        "votes": result.get("votes")
    }


def run_scan():
    global results, last_scan

    updated = {}
    for pair in PAIRS:
        updated[pair["id"]] = scan_one(pair)

    with lock:
        results = updated
        last_scan = int(time.time())

    return updated


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


@app.route("/api/state")
def api_state():
    status = feed.status() if feed else {}

    with lock:
        current = dict(results)
        scan_time = last_scan

    return jsonify({
        "connection": (
            "CONNECTED" if status.get("connected")
            else "WAITING FOR LIVE TICKS"
        ),
        "provider": status.get("provider"),
        "market_type": status.get("market_type"),
        "feed_error": status.get("last_error"),
        "matched": status.get("matched", {}),
        "ticks": status.get("ticks_received", 0),
        "candles": store.count(),
        "last_scan": scan_time,
        "results": current
    })


@app.route("/api/scan", methods=["POST"])
def api_scan():
    try:
        data = run_scan()
        return jsonify({
            "ok": True,
            "message": "Scan completed",
            "results": data
        })
    except Exception as exc:
        log.exception("Scan endpoint failed")
        return jsonify({
            "ok": False,
            "message": str(exc)[:200]
        }), 500


def feed_worker():
    global feed

    feed = MultiFeed(
        assets=[
            "AUDCHF",
            "AUDCHF_OTC",
            "USDBDT_OTC"
        ],
        periods=[60]
    )
    feed.start(store)

    while True:
        time.sleep(5)


def scanner_worker():
    while True:
        try:
            run_scan()
        except Exception:
            log.exception("Scanner failed")
        time.sleep(SCAN_INTERVAL)


def main():
    threading.Thread(
        target=feed_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=scanner_worker,
        daemon=True
    ).start()

    log.info("QX QUANT starting on port %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )


if __name__ == "__main__":
    main()