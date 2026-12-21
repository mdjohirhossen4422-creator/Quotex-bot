#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging

from flask import Flask, jsonify, render_template_string
from candle_store import CandleStore, MultiFeed
from scan import analyze_pair

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
MIN_CANDLES = 8
FRESH_SECONDS = 90
SCAN_INTERVAL = 5

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s"
)
log = logging.getLogger("QX_3_PAIR")

app = Flask(__name__)
store = CandleStore()

feed = None
lock = threading.RLock()

PAIRS = [
    {
        "id": "AUDCHF",
        "name": "AUD/CHF",
        "symbol": "AUDCHF",
        "otc": False
    },
    {
        "id": "AUDCHF_OTC",
        "name": "AUD/CHF (OTC)",
        "symbol": "AUDCHF_OTC",
        "otc": True
    },
    {
        "id": "USDBDT_OTC",
        "name": "USD/BDT (OTC)",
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
        "ticks": 0,
        "status": "WAIT",
        "message": "Press START to check"
    }
    for p in PAIRS
}

HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport"
 content="width=device-width,initial-scale=1">

<title>QX QUANT 3 PAIR</title>

<style>
*{box-sizing:border-box}

body{
 margin:0;
 background:#08111f;
 color:#fff;
 font-family:Arial,sans-serif
}

header{
 background:#12233b;
 padding:20px;
 text-align:center
}

h1{
 color:#36c9ff;
 margin:0
}

main{
 max-width:650px;
 margin:auto;
 padding:14px
}

.card{
 background:#14243a;
 border:1px solid #294361;
 border-radius:15px;
 padding:16px;
 margin-bottom:13px
}

.pair{
 display:flex;
 align-items:center;
 justify-content:space-between;
 gap:10px
}

.signal{
 font-size:25px;
 font-weight:bold;
 padding:9px 14px;
 border-radius:9px;
 background:#25364c;
 color:#ffc857;
 min-width:90px;
 text-align:center
}

.UP{color:#00e5a0}
.DOWN{color:#ff526b}
.WAIT{color:#ffc857}

button{
 width:100%;
 padding:18px;
 border:0;
 border-radius:12px;
 background:#087df5;
 color:white;
 font-size:20px;
 font-weight:bold
}

button:disabled{
 opacity:.6
}

small{
 color:#9bb1cc
}

.info{
 font-size:13px;
 color:#a9bdd6;
 line-height:1.6
}

.timer{
 font-size:42px;
 font-weight:bold;
 color:#36c9ff;
 text-align:center;
 letter-spacing:3px;
 margin:12px 0
}

.timer-label{
 text-align:center;
 color:#9bb1cc;
 font-size:12px
}

.grid{
 display:grid;
 grid-template-columns:1fr 1fr;
 gap:10px;
 margin-top:12px
}

.stat{
 background:#0b192b;
 padding:12px;
 border-radius:9px
}

.stat b{
 display:block;
 margin-top:5px;
 font-size:18px
}
</style>
</head>

<body>

<header>
<h1>QUOTEX 3 PAIR AI</h1>

<p>M1 • 8 CANDLE ANALYSIS</p>

<div id="connection">STARTING...</div>

<div class="timer-label">NEXT M1 CANDLE</div>

<div id="timer" class="timer">01:00</div>

<div class="timer-label">
COUNTDOWN • UPDATES EVERY SECOND
</div>

</header>

<main>

<section class="card">

<h3>THREE MARKET SIGNALS</h3>

<div id="pairs"></div>

<br>

<button id="start" onclick="startScan()">
⭐ START / GENERATE
</button>

<p class="info" id="message">
Press START to scan all three pairs.
</p>

</section>

<section class="card">

<h3>LIVE DATA STATUS</h3>

<div class="grid">

 <div class="stat">
  <small>Live ticks</small>
  <b id="ticks">0</b>
 </div>

 <div class="stat">
  <small>Saved candles</small>
  <b id="candles">0</b>
 </div>

</div>

</section>

<section class="card info">

<b>ENGINE</b><br>

M1 timeframe • 8 completed candles<br>
Separate analysis for every pair.<br><br>

SIGNAL ONLY — NO AUTO TRADING.<br>
Confidence is a technical score, not a guarantee.

</section>

</main>

<script>

const names = [
 ["AUDCHF","AUD/CHF"],
 ["AUDCHF_OTC","AUD/CHF (OTC)"],
 ["USDBDT_OTC","USD/BDT (OTC)"]
];

function updateTimer(){

 const seconds =
  60 - (Math.floor(Date.now()/1000) % 60);

 document.getElementById("timer").textContent =
  "0" + Math.floor(seconds/60) + ":" +
  String(seconds%60).padStart(2,"0");
}

function draw(data){

 const root=document.getElementById("pairs");

 root.innerHTML="";

 names.forEach(([id,name])=>{

  const x=data.results[id] || {};

  const signal=x.signal || "WAIT";

  const card=document.createElement("div");
  card.className="card";

  const row=document.createElement("div");
  row.className="pair";

  const title=document.createElement("b");
  title.textContent=name;

  const badge=document.createElement("div");
  badge.className="signal "+signal;
  badge.textContent=signal;

  row.append(title,badge);
  card.append(row);

  const info=document.createElement("p");
  info.className="info";

  info.textContent =
    (x.message || "Waiting") +
    " | Candles: " + (x.candles || 0) + "/8" +
    " | Confidence: " + (x.confidence || 0) + "%";

  card.append(info);
  root.append(card);

 });
}

async function refresh(){

 try{

  const r=await fetch(
   "/api/state",
   {cache:"no-store"}
  );

  const d=await r.json();

  draw(d);

  document.getElementById("connection").textContent =
    d.connection || "UNKNOWN";

  document.getElementById("ticks").textContent =
    d.ticks || 0;

  document.getElementById("candles").textContent =
    d.candles || 0;

 }catch(e){

  document.getElementById("connection").textContent =
    "DASHBOARD ERROR";

 }
}

async function startScan(){

 const b=document.getElementById("start");

 b.disabled=true;
 b.textContent="SCANNING THREE PAIRS...";

 try{

  const r=await fetch(
   "/api/start",
   {method:"POST"}
  );

  const d=await r.json();

  document.getElementById("message").textContent =
    d.message || "Checking feed";

  if(!r.ok){
   throw new Error(d.message || "Feed is not ready");
  }

  await fetch("/api/scan",{method:"POST"});

  await refresh();

 }catch(e){

  document.getElementById("message").textContent =
    e.message;

 }finally{

  b.disabled=false;
  b.textContent="⭐ START / GENERATE";

 }
}

updateTimer();
refresh();

setInterval(updateTimer,1000);
setInterval(refresh,2500);

</script>

</body>
</html>
"""


def normalize(value):
    return "".join(
        c for c in str(value).upper()
        if c.isalnum()
    )


def fresh_tick(symbol, status):

    ticks = status.get("last_tick", {})
    now = time.time()

    for name, stamp in ticks.items():

        if normalize(name) != normalize(symbol):
            continue

        try:

            stamp = float(stamp)

            if stamp > 100000000000:
                stamp /= 1000

            return 0 <= now - stamp <= FRESH_SECONDS

        except Exception:
            return False

    return False


def scan_one(pair, fs):

    name = pair["name"]
    symbol = pair["symbol"]

    # OTC feed is not currently connected.
    # Never generate fake OTC signals.

    if pair["otc"]:

        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": 0,
            "ticks": 0,
            "status": "WAIT",
            "message": "OTC FEED NOT CONNECTED"
        }

    assets = store.assets()

    actual = next(
        (
            x for x in assets
            if normalize(x) == normalize(symbol)
        ),
        None
    )

    if not actual:

        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": 0,
            "ticks": 0,
            "status": "WAIT",
            "message": "AUD/CHF Forex pair not found"
        }

    if not fresh_tick(actual, fs):

        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": 0,
            "ticks": fs.get("ticks_received", 0),
            "status": "WAIT",
            "message": "No fresh live tick"
        }

    candles = store.get_candles(
        actual,
        PERIOD,
        120,
        True
    )

    count = len(candles)

    if count < MIN_CANDLES:

        return {
            "name": name,
            "signal": "WAIT",
            "confidence": 0,
            "candles": count,
            "ticks": fs.get("ticks_received", 0),
            "status": "WAIT",
            "message": "Collecting completed M1 candles"
        }

    item = analyze_pair(
        actual,
        store,
        period=PERIOD
    )

    signal = str(
        item.get("signal", "WAIT")
    ).upper()

    confidence = float(
        item.get("confidence", 0) or 0
    )

    if signal not in ("UP", "DOWN"):
        signal = "WAIT"

    return {
        "name": name,
        "signal": signal,
        "confidence": round(confidence, 1),
        "candles": count,
        "ticks": fs.get("ticks_received", 0),
        "status": item.get("status", "WAIT"),
        "message": item.get("note", "Analysis complete")
    }


def run_all():

    global results

    fs = feed.status() if feed else {}

    new_results = {}

    for pair in PAIRS:

        try:

            new_results[pair["id"]] = scan_one(
                pair,
                fs
            )

        except Exception as exc:

            log.exception(
                "Pair scan failed: %s",
                pair["name"]
            )

            new_results[pair["id"]] = {
                "name": pair["name"],
                "signal": "WAIT",
                "confidence": 0,
                "candles": 0,
                "ticks": 0,
                "status": "ERROR",
                "message": str(exc)[:120]
            }

    with lock:
        results = new_results

    return new_results


@app.route("/")
def home():

    return render_template_string(HTML)


@app.route("/health")
def health():

    return jsonify(status="ok")


@app.route("/api/state")
def api_state():

    fs = feed.status() if feed else {}

    return jsonify({

        "connection": (
            "CONNECTED" if fs.get("connected")
            else "WAITING FOR FEED"
        ),

        "provider": fs.get(
            "provider",
            "Not connected"
        ),

        "ticks": fs.get(
            "ticks_received",
            0
        ),

        "candles": store.count(),

        "results": results

    })


@app.route("/api/start", methods=["POST"])
def api_start():

    if not feed:

        return jsonify(
            ok=False,
            message="Feed is starting"
        ), 503

    try:

        feed.start(store)

        return jsonify(
            ok=True,
            message="Checking all three pairs"
        )

    except Exception as exc:

        return jsonify(
            ok=False,
            message=str(exc)
        ), 503


@app.route("/api/scan", methods=["POST"])
def api_scan():

    data = run_all()

    return jsonify(
        ok=True,
        results=data
    )


def feed_worker():

    global feed

    while True:

        try:

            feed = MultiFeed(
                assets=["AUDCHF"],
                periods=[PERIOD]
            )

            feed.start(store)

            log.info("Forex feed started")

            while True:
                time.sleep(5)

        except Exception:

            log.exception("Feed worker error")

            try:

                if feed:
                    feed.stop()

            except Exception:
                pass

            time.sleep(10)


def scanner_worker():

    while True:

        try:
            run_all()

        except Exception:
            log.exception("Scanner error")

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

    log.info("QX 3 PAIR DASHBOARD STARTING")

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )


if __name__ == "__main__":
    main()