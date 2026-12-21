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


PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
MIN_CANDLES = 8

MIN_CONFIDENCE = float(
    os.getenv("MIN_CONFIDENCE", "58")
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)

log = logging.getLogger("QX_QUANT")

app = Flask(__name__)

store = CandleStore()
lock = threading.RLock()
feed = None

state = {
    "connection": "STARTING",
    "provider": "Biquote",
    "busy": False,
    "engine": "QX ULTRA 8 CANDLE",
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
    "message": "Starting market feed",
    "last_update": None,
    "feed_error": None
}


HTML = r"""
<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport"
 content="width=device-width,initial-scale=1">

<title>QX QUANT</title>

<style>
*{box-sizing:border-box}
body{
 margin:0;
 background:#080e1b;
 color:#fff;
 font-family:Arial,sans-serif
}
header{
 text-align:center;
 padding:20px;
 background:#101c31
}
h1{color:#32c8ff;margin:0}
main{max-width:850px;margin:auto;padding:14px}
.card{
 background:#111e33;
 border:1px solid #253b5c;
 border-radius:15px;
 padding:16px;
 margin-bottom:14px
}
.signal{
 text-align:center;
 padding:24px;
 font-size:52px;
 font-weight:bold;
 background:#192a40;
 border-radius:12px;
 color:#ffc857
}
.UP{color:#00e5a0!important}
.DOWN{color:#ff536b!important}
.WAIT{color:#ffc857!important}
button{
 width:100%;
 padding:17px;
 border:0;
 border-radius:12px;
 color:white;
 font-size:18px;
 background:#087ef5;
 margin-top:14px
}
button:disabled{opacity:.6}
.grid{
 display:grid;
 grid-template-columns:1fr 1fr;
 gap:10px
}
.stat{
 background:#0b172a;
 padding:13px;
 border-radius:10px
}
small{color:#8da6c5}
strong{
 display:block;
 font-size:20px;
 margin-top:6px;
 overflow-wrap:anywhere
}
.note{
 font-size:12px;
 color:#95abc8;
 line-height:1.7
}
table{width:100%;border-collapse:collapse}
td,th{
 text-align:left;
 padding:10px 4px;
 border-bottom:1px solid #293b54
}
.bar{
 height:10px;
 background:#263750;
 border-radius:10px;
 overflow:hidden
}
.bar span{
 display:block;
 height:100%;
 width:0;
 background:#08c995
}
</style>
</head>

<body>

<header>
<h1>QUOTEX AI ULTRA</h1>
<div class="note">
100 SENSOR HYBRID • MARKET DATA • M1
</div>
<p id="conn">STARTING</p>
</header>

<main>

<section class="card">
<div class="note" style="text-align:center">
LATEST SIGNAL
</div>

<div id="signal" class="signal WAIT">WAIT</div>

<p id="pair" style="text-align:center">
Waiting for market data
</p>

<button id="start" onclick="startBot()">
⭐ START / GENERATE
</button>
</section>


<section class="card">
<h3>LIVE MARKET STATUS</h3>

<div class="grid">

<div class="stat">
<small>Provider</small>
<strong>Biquote</strong>
</div>

<div class="stat">
<small>M1 Timer</small>
<strong id="timer">--s</strong>
</div>

<div class="stat">
<small>Active Pairs</small>
<strong id="pairs">0</strong>
</div>

<div class="stat">
<small>Saved M1 Candles</small>
<strong id="candles">0</strong>
</div>

<div class="stat">
<small>Live Ticks</small>
<strong id="ticks">0</strong>
</div>

<div class="stat">
<small>Ready Pairs</small>
<strong id="ready">0</strong>
</div>

</div>
</section>


<section class="card">
<h3>8 COMPLETED CANDLE ANALYSIS</h3>

<div id="count">0 / 8</div>

<div class="bar">
<span id="bar"></span>
</div>

<p id="message" class="note">
Waiting for provider data...
</p>
</section>


<section class="card">
<h3>SIGNAL DETAILS</h3>

<div class="grid">

<div class="stat">
<small>Confidence score</small>
<strong id="confidence">--</strong>
</div>

<div class="stat">
<small>Agreement</small>
<strong id="agreement">--</strong>
</div>

<div class="stat">
<small>Scanned pairs</small>
<strong id="scanned">0</strong>
</div>

<div class="stat">
<small>Sensors</small>
<strong>100 weighted rules</strong>
</div>

</div>
</section>


<section class="card">
<h3>MARKET SIGNALS</h3>

<table>
<thead>
<tr>
<th>PAIR</th>
<th>SIGNAL</th>
<th>SCORE</th>
</tr>
</thead>
<tbody id="signals"></tbody>
</table>
</section>


<section class="card">
<h3>RECENT HISTORY</h3>
<p id="history" class="note">No signal history</p>
</section>


<section class="card note">
SIGNAL ONLY • NO AUTO TRADING.

Provider data is not confirmed Quotex OTC data.
Confidence is a technical score, not a win probability
or guarantee.
</section>

</main>


<script>
const $ = id => document.getElementById(id);

function safe(v){
 return String(v ?? '').replace(/[&<>"']/g,c=>({
  '&':'&amp;',
  '<':'&lt;',
  '>':'&gt;',
  '"':'&quot;',
  "'":'&#39;'
 }[c]));
}

async function refresh(){
 try{
  const response = await fetch(
   '/api/state',
   {cache:'no-store'}
  );

  const d = await response.json();

  $('conn').textContent =
   d.connection + ' • ' + (d.provider || 'Biquote');

  $('pairs').textContent = d.pair_count;
  $('candles').textContent = d.candles;
  $('ticks').textContent = d.ticks;
  $('ready').textContent = d.ready;
  $('scanned').textContent = d.scanned;

  $('count').textContent =
   d.completed_candles + ' / 8';

  $('bar').style.width =
   (d.completed_candles / 8 * 100) + '%';

  $('message').textContent =
   d.message + (d.feed_error ? ' | ' + d.feed_error : '');

  $('signal').textContent = d.signal || 'WAIT';

  $('signal').className =
   'signal ' + (d.signal || 'WAIT');

  const best = (d.latest || [])[0];

  $('pair').textContent =
   best ? best.pair : 'No qualifying signal';

  $('confidence').textContent =
   best ? best.confidence + '%' : '--';

  $('agreement').textContent =
   best && best.agreement != null
    ? best.agreement + '%'
    : '--';

  $('signals').innerHTML =
   (d.latest || []).map(x =>
    '<tr><td>' + safe(x.pair) +
    '</td><td class="' + safe(x.signal) +
    '">' + safe(x.signal) +
    '</td><td>' + safe(x.confidence) +
    '%</td></tr>'
   ).join('') ||
   '<tr><td colspan="3">Waiting for data</td></tr>';

  $('history').textContent =
   (d.history || []).join(' | ') || 'No signal history';

  $('timer').textContent =
   (59 - (d.server_time % 60)) + 's';

 }catch(e){
  $('message').textContent =
   'Dashboard error: ' + e.message;
 }
}


async function startBot(){
 const button = $('start');

 button.disabled = true;
 button.textContent = 'STARTING...';

 try{
  const response = await fetch(
   '/api/start',
   {method:'POST'}
  );

  const data = await response.json();

  $('message').textContent = data.message;

  await fetch('/api/scan',{method:'POST'});
  await refresh();

 }catch(e){
  $('message').textContent =
   'Start failed: ' + e.message;
 }finally{
  button.disabled = false;
  button.textContent = '⭐ START / GENERATE';
 }
}

refresh();
setInterval(refresh,2500);
</script>

</body>
</html>
"""


def get_assets():
    try:
        return store.assets()
    except Exception:
        log.exception("Asset list error")
        return []


def run_scan():
    with lock:
        if state["busy"]:
            return False, "Scan already running"

        state["busy"] = True

    try:
        assets = get_assets()
        results = []
        ready = 0
        best_count = 0

        for pair in assets:
            rows = store.get_candles(
                pair,
                PERIOD,
                120,
                True
            )

            best_count = max(best_count, len(rows))

            if len(rows) < MIN_CANDLES:
                continue

            ready += 1

            item = analyze_pair(
                pair,
                store,
                period=PERIOD
            )

            if not isinstance(item, dict):
                continue

            signal = str(
                item.get("signal", "WAIT")
            ).upper()

            confidence = float(
                item.get("confidence", 0) or 0
            )

            if (
                signal in ("UP", "DOWN")
                and confidence >= MIN_CONFIDENCE
            ):
                agreement = item.get("agreement")

                results.append({
                    "pair": pair,
                    "signal": signal,
                    "confidence": round(confidence, 1),
                    "agreement": (
                        round(float(agreement), 1)
                        if agreement is not None
                        else None
                    ),
                    "status": item.get(
                        "status", "PREVIEW"
                    ),
                    "note": item.get("note", "")
                })

        results.sort(
            key=lambda x: -x["confidence"]
        )

        with lock:
            state.update({
                "ready": ready,
                "scanned": len(assets),
                "completed_candles": min(8, best_count),
                "latest": results,
                "last_update": int(time.time())
            })

            if results:
                top = results[0]

                state["signal"] = top["signal"]

                state["history"].appendleft(
                    "{} {} {}%".format(
                        top["pair"],
                        top["signal"],
                        top["confidence"]
                    )
                )

                state["message"] = (
                    "Technical analysis complete"
                )

            else:
                state["signal"] = "WAIT"

                if ready == 0:
                    state["message"] = (
                        "Collecting 8 completed M1 candles"
                    )
                else:
                    state["message"] = (
                        "No direction passed technical filters"
                    )

        return True, state["message"]

    except Exception as exc:
        log.exception("Scan failed")

        with lock:
            state["signal"] = "WAIT"
            state["message"] = (
                "Scan error: " + str(exc)[:160]
            )

        return False, state["message"]

    finally:
        with lock:
            state["busy"] = False


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify(
        status="ok",
        time=int(time.time())
    )


@app.route("/api/state")
def api_state():
    fs = feed.status() if feed else {}

    with lock:
        state["connection"] = (
            "CONNECTED"
            if fs.get("connected")
            else (
                "ERROR"
                if fs.get("last_error")
                else "CONNECTING"
            )
        )

        state["feed_error"] = fs.get("last_error")
        state["pair_count"] = len(get_assets())
        state["candles"] = store.count()
        state["ticks"] = store.total_ticks()

        payload = dict(state)
        payload["history"] = list(state["history"])
        payload["server_time"] = int(time.time())
        payload["feed"] = fs

        return jsonify(payload)


@app.route("/api/start", methods=["POST"])
def api_start():
    if feed:
        try:
            feed.start(store)

            return jsonify(
                ok=True,
                message="Market feed start requested"
            )

        except Exception as exc:
            return jsonify(
                ok=False,
                message=str(exc)
            ), 503

    return jsonify(
        ok=False,
        message="Feed worker is starting; retry shortly"
    ), 503


@app.route("/api/scan", methods=["POST"])
def api_scan():
    ok, message = run_scan()

    return jsonify(
        ok=ok,
        message=message
    )


def feed_worker():
    global feed

    while True:
        try:
            feed = MultiFeed(
                assets=[],
                periods=[PERIOD]
            )

            feed.start(store)

            log.info("Market feed worker started")

            while True:
                time.sleep(3)

                fs = feed.status()

                with lock:
                    state["connection"] = (
                        "CONNECTED"
                        if fs.get("connected")
                        else (
                            "ERROR"
                            if fs.get("last_error")
                            else "CONNECTING"
                        )
                    )

                    state["feed_error"] = fs.get(
                        "last_error"
                    )

        except Exception as exc:
            log.exception("Feed worker error")

            with lock:
                state["connection"] = "ERROR"
                state["feed_error"] = str(exc)[:180]

            try:
                if feed:
                    feed.stop()
            except Exception:
                pass

            time.sleep(12)


def scanner_worker():
    while True:
        try:
            run_scan()
        except Exception:
            log.exception("Scanner loop failed")

        time.sleep(SCAN_INTERVAL)


def main():
    threading.Thread(
        target=feed_worker,
        daemon=True,
        name="feed-worker"
    ).start()

    threading.Thread(
        target=scanner_worker,
        daemon=True,
        name="scanner"
    ).start()

    log.info(
        "QX QUANT starting on port %s",
        PORT
    )

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )


if __name__ == "__main__":
    main()
