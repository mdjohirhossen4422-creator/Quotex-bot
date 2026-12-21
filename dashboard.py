#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging

from collections import deque
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore, MultiFeed
from scan import analyze_pair

# ==============================
# CONFIGURATION
# ==============================

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
MIN_CANDLES = 8
MIN_CONFIDENCE = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QUOTEX_ULTRA")

app = Flask(__name__)

store = CandleStore()

lock = threading.RLock()

state = {
    "connection": "STARTING",
    "auto_analysis": True,
    "busy": False,
    "engine": "100 SENSOR HYBRID",
    "sensor_count": 100,
    "timeframe": "M1",
    "pair_count": 0,
    "candles": 0,
    "ticks": 0,
    "ready": 0,
    "scanned": 0,
    "completed_candles": 0,
    "signal": "WAIT",
    "latest": [],
    "history": deque(maxlen=30),
    "message": "Waiting for real OTC market data",
    "last_update": None,
}

# ==============================
# DASHBOARD DESIGN
# ==============================

HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport"
 content="width=device-width, initial-scale=1">

<title>QUOTEX AI ULTRA</title>

<style>
*{box-sizing:border-box}

body{
 margin:0;
 background:#080e1b;
 color:#fff;
 font-family:Arial,sans-serif;
}

header{
 text-align:center;
 padding:22px 10px;
 background:#101c31;
 border-bottom:1px solid #263c5d;
}

h1{
 margin:0;
 color:#32c8ff;
 font-size:27px;
 letter-spacing:1px;
}

.subtitle{
 color:#8fa9ca;
 font-size:12px;
 margin-top:8px;
}

.container{
 max-width:850px;
 margin:auto;
 padding:14px;
}

.card{
 background:#111e33;
 border:1px solid #253b5c;
 border-radius:15px;
 padding:16px;
 margin-bottom:14px;
}

.signal{
 background:#192a40;
 border-radius:13px;
 text-align:center;
 padding:25px 10px;
 font-size:52px;
 font-weight:bold;
 color:#ffc857;
}

.UP{color:#00e5a0!important}
.DOWN{color:#ff536b!important}
.WAIT{color:#ffc857!important}

.status{
 display:inline-block;
 padding:7px 13px;
 border-radius:20px;
 background:#143d35;
 color:#00e5a0;
 font-size:12px;
}

button{
 width:100%;
 padding:17px;
 border:0;
 border-radius:12px;
 color:white;
 font-size:18px;
 font-weight:bold;
 background:#087ef5;
 margin-top:14px;
 cursor:pointer;
}

button:disabled{opacity:.5}

.grid{
 display:grid;
 grid-template-columns:1fr 1fr;
 gap:10px;
}

.stat{
 background:#0b172a;
 padding:14px;
 border-radius:11px;
}

.stat small{
 color:#8da6c5;
 font-size:12px;
}

.stat strong{
 display:block;
 font-size:21px;
 margin-top:8px;
}

.progress{
 height:12px;
 background:#263750;
 border-radius:20px;
 overflow:hidden;
 margin-top:12px;
}

.bar{
 height:100%;
 width:0%;
 background:#08c995;
 transition:.3s;
}

table{
 width:100%;
 border-collapse:collapse;
 font-size:13px;
}

th,td{
 padding:12px 5px;
 text-align:left;
 border-bottom:1px solid #293b54;
}

th{color:#8da6c5}

.note{
 font-size:12px;
 color:#95abc8;
 line-height:1.7;
}

.section-title{
 font-size:16px;
 margin:0 0 15px;
}

footer{
 text-align:center;
 color:#8399b6;
 font-size:11px;
 padding:15px;
}

@media(max-width:380px){
 h1{font-size:23px}
 .signal{font-size:43px}
}
</style>
</head>

<body>

<header>
<h1>QUOTEX AI ULTRA</h1>
<div class="subtitle">
100 SENSOR HYBRID • OTC MARKET • M1
</div>
<br>
<span class="status" id="auto">AUTO ANALYSIS ON</span>
</header>

<div class="container">

<div class="card">

<div style="text-align:center;color:#8fa9ca">
LATEST SIGNAL
</div>

<div id="signal" class="signal WAIT">
WAIT
</div>

<div id="pair"
 style="text-align:center;margin-top:13px">
Waiting for market data
</div>

<button id="start" onclick="startScan()">
⭐ START / GENERATE
</button>

</div>

<div class="card">

<h3 class="section-title">MARKET STATUS</h3>

<div class="grid">

<div class="stat">
<small>Connection</small>
<strong id="connection">STARTING</strong>
</div>

<div class="stat">
<small>Timeframe</small>
<strong>M1</strong>
</div>

<div class="stat">
<small>Market Pairs</small>
<strong id="pairs">0</strong>
</div>

<div class="stat">
<small>Total Candles</small>
<strong id="candles">0</strong>
</div>

<div class="stat">
<small>Ticks</small>
<strong id="ticks">0</strong>
</div>

<div class="stat">
<small>Ready Pairs</small>
<strong id="ready">0</strong>
</div>

</div>
</div>

<div class="card">

<h3 class="section-title">
AUTO 8 CANDLE ANALYSIS
</h3>

<div class="grid">

<div class="stat">
<small>Candle Progress</small>
<strong id="candle-count">0 / 8</strong>
</div>

<div class="stat">
<small>AI Sensors</small>
<strong>100</strong>
</div>

</div>

<div class="progress">
<div class="bar" id="bar"></div>
</div>

<p class="note" id="message">
Waiting for real completed candles...
</p>

</div>

<div class="card">

<h3 class="section-title">
AI SIGNAL DETAILS
</h3>

<div class="grid">

<div class="stat">
<small>Confidence</small>
<strong id="confidence">--</strong>
</div>

<div class="stat">
<small>Agreement</small>
<strong id="agreement">--</strong>
</div>

<div class="stat">
<small>Scanned Pairs</small>
<strong id="scanned">0</strong>
</div>

<div class="stat">
<small>Priority Pair</small>
<strong>AUD/CHF OTC</strong>
</div>

</div>
</div>

<div class="card">

<h3 class="section-title">
LIVE OTC SIGNALS
</h3>

<table>
<thead>
<tr>
<th>PAIR</th>
<th>SIGNAL</th>
<th>CONFIDENCE</th>
</tr>
</thead>

<tbody id="signals">
<tr>
<td colspan="3">Waiting for market data</td>
</tr>
</tbody>
</table>

</div>

<div class="card">

<h3 class="section-title">
RECENT HISTORY
</h3>

<div id="history" class="note">
No signal history
</div>

</div>

<div class="card">
<p class="note">
SIGNAL ONLY • NO AUTOMATIC TRADING.

Confidence is a technical estimate, not a guarantee.
Signals require real market feed data.
Eight candles are a minimum analysis threshold,
not a guarantee of accuracy.
</p>
</div>

</div>

<footer>
QUOTEX AI ULTRA • M1 OTC
</footer>

<script>

async function refresh(){

 try{

  const response = await fetch('/api/state');
  const d = await response.json();

  document.getElementById('connection').textContent =
    d.connection;

  document.getElementById('pairs').textContent =
    d.pair_count;

  document.getElementById('candles').textContent =
    d.candles;

  document.getElementById('ticks').textContent =
    d.ticks;

  document.getElementById('ready').textContent =
    d.ready;

  document.getElementById('scanned').textContent =
    d.scanned;

  document.getElementById('candle-count').textContent =
    d.completed_candles + ' / 8';

  document.getElementById('bar').style.width =
    Math.min(100,d.completed_candles / 8 * 100) + '%';

  document.getElementById('message').textContent =
    d.message;

  document.getElementById('auto').textContent =
    d.auto_analysis ? 'AUTO ANALYSIS ON' : 'AUTO ANALYSIS OFF';

  const signal = document.getElementById('signal');

  signal.textContent = d.signal || 'WAIT';
  signal.className = 'signal ' + (d.signal || 'WAIT');

  document.getElementById('pair').textContent =
    d.latest.length ? d.latest[0].pair : 'No confirmed signal';

  document.getElementById('confidence').textContent =
    d.latest.length ? d.latest[0].confidence + '%' : '--';

  document.getElementById('agreement').textContent =
    d.latest.length && d.latest[0].agreement != null
    ? d.latest[0].agreement + '%' : '--';

  let rows = '';

  for(const x of d.latest){

   rows += `<tr>
   <td>${x.pair}</td>
   <td class="${x.signal}">${x.signal}</td>
   <td>${x.confidence}%</td>
   </tr>`;

  }

  document.getElementById('signals').innerHTML =
    rows || '<tr><td colspan="3">WAITING</td></tr>';

  document.getElementById('history').textContent =
    d.history.join(' | ') || 'No signal history';

 }catch(e){

  document.getElementById('message').textContent =
    'Dashboard connection error';

 }

}

async function startScan(){

 const b = document.getElementById('start');

 b.disabled = true;
 b.textContent = 'ANALYZING...';

 try{

  const response = await fetch('/api/scan',{
   method:'POST'
  });

  const data = await response.json();

  document.getElementById('message').textContent =
    data.message;

  await refresh();

 }catch(e){

  document.getElementById('message').textContent =
    'Scan failed';

 }

 b.disabled = false;
 b.textContent = '⭐ START / GENERATE';

}

refresh();
setInterval(refresh,3000);

</script>

</body>
</html>
"""

# ==============================
# DATA HELPERS
# ==============================

def get_assets():

    try:
        assets = store.get_assets()

        if assets:
            return list(assets)

    except Exception as e:
        log.warning("Asset error: %s", e)

    return []


def get_candles(pair):

    try:
        return store.get_candles(
            pair,
            PERIOD,
            limit=120
        ) or []

    except Exception as e:
        log.warning("Candle error %s: %s", pair, e)
        return []


def get_count(method):

    try:
        return int(getattr(store, method)())
    except Exception:
        return 0


# ==============================
# AUTO ANALYSIS
# ==============================

def run_scan():

    with lock:

        if state["busy"]:
            return False, "Analysis already running"

        state["busy"] = True

    results = []

    try:

        assets = get_assets()

        if not assets:

            state["signal"] = "WAIT"
            state["message"] = "Waiting for real OTC market data"

            return False, state["message"]

        assets.sort(
            key=lambda p: (
                0 if "AUDCHF" in p.upper() else 1,
                p
            )
        )

        ready_pairs = 0
        best_candle_count = 0

        for pair in assets:

            candles = get_candles(pair)

            if len(candles) > best_candle_count:
                best_candle_count = len(candles)

            if len(candles) < MIN_CANDLES:
                continue

            ready_pairs += 1

            try:

                result = analyze_pair(pair, candles)

                if not isinstance(result, dict):
                    continue

                signal = str(
                    result.get("signal", "WAIT")
                ).upper()

                if signal not in ("UP", "DOWN"):
                    continue

                confidence = float(
                    result.get("confidence", 0)
                )

                if confidence <= 1:
                    confidence *= 100

                agreement = result.get("agreement")

                if agreement is not None:

                    agreement = float(agreement)

                    if agreement <= 1:
                        agreement *= 100

                if confidence < MIN_CONFIDENCE:
                    continue

                results.append({
                    "pair": pair,
                    "signal": signal,
                    "confidence": round(confidence, 1),
                    "agreement": (
                        round(agreement, 1)
                        if agreement is not None else None
                    )
                })

            except Exception as e:

                log.warning(
                    "Analysis failed for %s: %s",
                    pair,
                    e
                )

        results.sort(
            key=lambda x: (
                0 if "AUDCHF" in x["pair"].upper() else 1,
                -x["confidence"]
            )
        )

        with lock:

            state["ready"] = ready_pairs
            state["scanned"] = len(assets)
            state["completed_candles"] = min(
                8,
                best_candle_count
            )

            state["latest"] = results

            if results:

                best = results[0]

                state["signal"] = best["signal"]

                state["history"].appendleft(
                    "{} {} {}%".format(
                        best["pair"],
                        best["signal"],
                        best["confidence"]
                    )
                )

                state["message"] = (
                    "Real-feed analysis completed"
                )

            else:

                state["signal"] = "WAIT"

                if ready_pairs == 0:

                    state["message"] = (
                        "Collecting 8 completed M1 candles"
                    )

                else:

                    state["message"] = (
                        "No signal passed technical filters"
                    )

        return True, state["message"]

    except Exception as e:

        log.exception("Analysis error")

        state["signal"] = "WAIT"
        state["message"] = str(e)

        return False, str(e)

    finally:

        with lock:
            state["busy"] = False


# ==============================
# FLASK ROUTES
# ==============================

@app.route("/")
def home():

    return render_template_string(HTML)


@app.route("/health")
def health():

    return jsonify({"status": "ok"})


@app.route("/api/state")
def api_state():

    assets = get_assets()

    with lock:

        state["pair_count"] = len(assets)

        state["candles"] = get_count(
            "count_candles"
        )

        state["ticks"] = get_count(
            "count_ticks"
        )

        return jsonify({
            "connection": state["connection"],
            "auto_analysis": state["auto_analysis"],
            "busy": state["busy"],
            "sensor_count": state["sensor_count"],
            "timeframe": state["timeframe"],
            "pair_count": state["pair_count"],
            "candles": state["candles"],
            "ticks": state["ticks"],
            "ready": state["ready"],
            "scanned": state["scanned"],
            "completed_candles": state["completed_candles"],
            "signal": state["signal"],
            "latest": state["latest"],
            "history": list(state["history"]),
            "message": state["message"],
        })


@app.route("/api/scan", methods=["POST"])
def api_scan():

    ok, message = run_scan()

    return jsonify({
        "ok": ok,
        "message": message
    })


# ==============================
# MARKET FEED
# ==============================

def feed_worker():

    while True:

        try:

            log.info("Starting market feed")

            feed = MultiFeed(
                assets=None,
                periods=[PERIOD],
                wait_instruments=75,
                verbose=True
            )

            feed.start()

            state["connection"] = "CONNECTED"

            while True:

                time.sleep(5)

                state["candles"] = get_count(
                    "count_candles"
                )

                state["ticks"] = get_count(
                    "count_ticks"
                )

                state["pair_count"] = len(
                    get_assets()
                )

        except Exception as e:

            log.exception("Market feed error: %s", e)

            state["connection"] = "ERROR"
            state["signal"] = "WAIT"
            state["message"] = "Market feed unavailable"

            time.sleep(15)


# ==============================
# BACKGROUND AUTO SCANNER
# ==============================

def background_scanner():

    log.info("AUTO ANALYSIS STARTED")

    while True:

        try:

            if state["auto_analysis"]:
                run_scan()

        except Exception:

            log.exception("Background scan failed")

        time.sleep(SCAN_INTERVAL)


# ==============================
# START APPLICATION
# ==============================

def main():

    threading.Thread(
        target=feed_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=background_scanner,
        daemon=True
    ).start()

    log.info(
        "QUOTEX AI ULTRA STARTED ON PORT %s",
        PORT
    )

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )


if __name__ == "__main__":
    main()
