#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT SMART DASHBOARD
M1 | Three pair display | Signal only
"""

import os
import time
import threading
import logging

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
log = logging.getLogger("QX")

app = Flask(__name__)
store = CandleStore()
feed = None

lock = threading.RLock()
last_scan = 0

PAIRS = [
    {
        "id": "AUDCHF",
        "name": "AUD/CHF",
        "symbol": "AUDCHF",
        "otc": False
    },
    {
        "id": "AUDCHF_OTC",
        "name": "AUD/CHF OTC",
        "symbol": "AUDCHF_OTC",
        "otc": True
    },
    {
        "id": "USDBDT_OTC",
        "name": "USD/BDT OTC",
        "symbol": "USDBDT_OTC",
        "otc": True
    }
]

results = {
    p["id"]: {
        "name": p["name"],
        "signal": "WAIT",
        "confidence": 0,
        "candles": 0,
        "status": "WAIT",
        "message": "Press START to scan"
    }
    for p in PAIRS
}


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport"
 content="width=device-width,initial-scale=1">
<title>QX QUANT SMART SIGNAL</title>

<style>
*{box-sizing:border-box}
body{
 margin:0;padding:14px;
 background:#07111f;color:#fff;
 font-family:Arial,sans-serif
}
header{
 text-align:center;padding:17px;
 background:#11263e;border-radius:14px
}
h1{color:#35ceff;font-size:23px;margin:5px}
.sub{color:#a9c0d9;font-size:12px}
#connection{margin:12px;color:#ffd166}
.timer{
 text-align:center;font-size:42px;
 font-weight:900;color:#36d0ff;
 margin:8px
}
main{max-width:650px;margin:auto}
.panel{
 background:#132840;border:1px solid #294763;
 padding:15px;border-radius:14px;margin-top:13px
}
button{
 width:100%;padding:18px;
 border:0;border-radius:12px;
 background:#087df5;color:white;
 font-size:20px;font-weight:900;
 margin-top:12px
}
button:disabled{opacity:.5}
.card{
 background:#091b2d;padding:14px;
 border-radius:12px;margin:10px 0
}
.pair{font-size:17px;font-weight:bold}
.signal{
 font-size:37px;font-weight:900;
 text-align:center;margin:12px
}
.UP{color:#00e6a0}
.DOWN{color:#ff6075}
.WAIT{color:#ffd166}
.meta{
 color:#b4c7db;font-size:12px;
 line-height:1.7
}
.grid{
 display:grid;grid-template-columns:1fr 1fr;
 gap:9px
}
.stat{
 background:#091b2d;padding:12px;
 border-radius:9px
}
.stat span{display:block;color:#9fb5ce;font-size:11px}
.stat b{font-size:19px;display:block;margin-top:6px}
.warning{
 color:#ffd166;font-size:12px;
 line-height:1.7
}
</style>
</head>

<body>
<header>
 <h1>QX QUANT SMART SIGNAL</h1>
 <div class="sub">M1 • EMA • RSI • ADX • MACD</div>
 <div id="connection">CONNECTING...</div>
 <div class="sub">NEXT M1 CANDLE</div>
 <div id="timer" class="timer">01:00</div>
</header>

<main>
 <section class="panel">
  <h3>THREE PAIR SIGNALS</h3>
  <div id="pairs"></div>

  <button id="start" onclick="startScan()">
   ⭐ START / GENERATE
  </button>

  <p id="message" class="meta">
   Press START to scan available live data.
  </p>
 </section>

 <section class="panel">
  <h3>LIVE FEED STATUS</h3>
  <div class="grid">
   <div class="stat">
    <span>Connection</span>
    <b id="feed">WAIT</b>
   </div>
   <div class="stat">
    <span>Received ticks</span>
    <b id="ticks">0</b>
   </div>
   <div class="stat">
    <span>Saved candles</span>
    <b id="candles">0</b>
   </div>
   <div class="stat">
    <span>Last scan</span>
    <b id="lastscan">—</b>
   </div>
  </div>
 </section>

 <section class="panel">
  <h3>IMPORTANT</h3>
  <p class="warning">
   AUDCHF uses the configured public Forex feed.
   It is not Quotex OTC data.
   AUDCHF OTC and USD/BDT OTC remain WAIT
   until a genuine feed for those symbols is connected.
   No fake signals. No automatic trading.
   Confidence is a technical score, not a win probability.
  </p>
 </section>
</main>

<script>
const pairList = [
 ["AUDCHF","AUD/CHF"],
 ["AUDCHF_OTC","AUD/CHF OTC"],
 ["USDBDT_OTC","USD/BDT OTC"]
];

function timerUpdate(){
 const sec = 60 - (Math.floor(Date.now()/1000)%60);
 document.getElementById("timer").textContent =
  "00:"+String(sec).padStart(2,"0");
}

function draw(data){
 const root = document.getElementById("pairs");
 root.innerHTML = "";

 pairList.forEach(([id,name])=>{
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
  const response = await fetch(
   "/api/state",{cache:"no-store"}
  );
  const data = await response.json();
  draw(data);
 }catch(error){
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
  const startResponse = await fetch(
   "/api/start",{method:"POST"}
  );
  const startData = await startResponse.json();

  message.textContent = startData.message || "Feed checked";

  const scanResponse = await fetch(
   "/api/scan",{method:"POST"}
  );
  const scanData = await scanResponse.json();

  if(!scanResponse.ok){
   message.textContent =
    scanData.message || "Scan failed";
  }

  await refresh();

 }catch(error){
  message.textContent = "ERROR: "+error.message;
 }finally{
  button.disabled = false;
  button.textContent = "⭐ START / GENERATE";
 }
}

timerUpdate();
refresh();

setInterval(timerUpdate,1000);
setInterval(refresh,3000);
</script>
</body>
</html>
"""


def normalize(value):
    return "".join(
        char for char in str(value).upper()
        if char.isalnum()
    )


def find_symbol(requested):
    if not feed:
        return None

    try:
        available = store.assets()
    except Exception:
        return None

    target = normalize(requested)

    for symbol in available:
        if normalize(symbol) == target:
            return symbol

    return None


def scan_pair(pair):
    name = pair["name"]

    if pair["otc"]:
        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": 0,
            "status": "WAIT",
            "message": "REAL OTC FEED NOT CONNECTED"
        }

    actual = find_symbol(pair["symbol"])

    if not actual:
        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": 0,
            "status": "WAIT",
            "message": "Pair not found in live feed"
        }

    try:
        candles = store.get_candles(
            actual,
            PERIOD,
            120,
            completed_only=True
        )

        count = len(candles)

        if count < 60:
            return {
                "name": name,
                "signal": "WAIT",
                "confidence": 0,
                "candles": count,
                "status": "WAIT",
                "message": "Collecting 60 completed candles"
            }

        analysis = analyze_pair(
            actual,
            store,
            period=PERIOD
        )

        signal = analysis.get("signal", "WAIT")

        if signal not in ("UP", "DOWN"):
            signal = "WAIT"

        return {
            "name": name,
            "signal": signal,
            "confidence": analysis.get("confidence", 0),
            "candles": count,
            "status": analysis.get("status", "WAIT"),
            "message": analysis.get("note", "Analysis complete"),
            "rsi": analysis.get("rsi"),
            "adx": analysis.get("adx")
        }

    except Exception as exc:
        log.exception("Pair scan failed: %s", name)

        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": 0,
            "status": "ERROR",
            "message": str(exc)[:150]
        }


def run_scan():
    global results, last_scan

    updated = {}

    for pair in PAIRS:
        updated[pair["id"]] = scan_pair(pair)

    with lock:
        results = updated
        last_scan = int(time.time())

    return updated


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({
        "status": "ok",
        "app": "QX QUANT SMART SIGNAL"
    })


@app.route("/api/state")
def api_state():
    feed_status = feed.status() if feed else {}

    with lock:
        current_results = dict(results)
        scan_time = last_scan

    return jsonify({
        "connection": (
            "CONNECTED"
            if feed_status.get("connected")
            else "WAITING FOR FEED"
        ),
        "provider": feed_status.get("provider"),
        "market_type": feed_status.get("market_type"),
        "feed_error": feed_status.get("last_error"),
        "ticks": feed_status.get("ticks_received", 0),
        "candles": store.count(),
        "last_scan": scan_time,
        "results": current_results
    })


@app.route("/api/start", methods=["POST"])
def api_start():
    if feed is None:
        return jsonify({
            "ok": False,
            "message": "Feed is starting; please retry"
        }), 503

    try:
        feed.start(store)
        return jsonify({
            "ok": True,
            "message": "Feed checked; scanning available data"
        })
    except Exception as exc:
        log.exception("Start failed")
        return jsonify({
            "ok": False,
            "message": str(exc)[:150]
        }), 503


@app.route("/api/scan", methods=["POST"])
def api_scan():
    return jsonify({
        "ok": True,
        "results": run_scan()
    })


def feed_worker():
    global feed

    while True:
        try:
            feed = MultiFeed(
                assets=["AUDCHF"],
                periods=[PERIOD]
            )

            feed.start(store)
            log.info("AUDCHF feed started")

            while True:
                time.sleep(5)

                status = feed.status()

                if status.get("last_error"):
                    log.warning(
                        "Feed: %s",
                        status["last_error"]
                    )

        except Exception:
            log.exception("Feed worker failed")

            try:
                if feed:
                    feed.stop()
            except Exception:
                pass

            time.sleep(10)


def scanner_worker():
    while True:
        try:
            run_scan()
        except Exception:
            log.exception("Scanner worker failed")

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

    log.info("QX QUANT started on port %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )


if __name__ == "__main__":
    main()