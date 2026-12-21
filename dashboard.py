#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging

from collections import deque
from flask import Flask, jsonify, render_template_string, request

from candle_store import CandleStore, MultiFeed
from scan import analyze_pair

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QUOTEX_AI_ULTRA")

app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

TARGET_PAIRS = [
    "AUDCHF_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
    "EURGBP_otc",
    "NZDUSD_otc",
    "USDCAD_otc",
    "USDCHF_otc",
    "AUDUSD_otc",
    "EURJPY_otc",
    "GBPJPY_otc",
    "CHFJPY_otc",
]

store = CandleStore()
feed = None

lock = threading.RLock()

state = {
    "connection": "STARTING",
    "busy": False,
    "engine": "QUOTEX AI ULTRA 100 SENSOR",
    "sensor_count": 100,
    "timeframe": "M1",
    "pair_count": 0,
    "candles": 0,
    "ticks": 0,
    "ready": 0,
    "scanned": 0,
    "signal": "WAIT",
    "latest": [],
    "history": deque(maxlen=100),
    "message": "Waiting for real market data",
    "last_update": None,
}


HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QUOTEX AI ULTRA</title>

<style>
*{box-sizing:border-box}
body{
    margin:0;
    background:#080d18;
    color:white;
    font-family:Arial,sans-serif;
}
header{
    padding:20px 12px;
    text-align:center;
    background:#101b30;
    border-bottom:1px solid #243654;
}
h1{margin:0;color:#39c5ff;font-size:25px}
.sub{color:#9baec8;font-size:12px;margin-top:8px}
.container{padding:14px;max-width:900px;margin:auto}
.card{
    background:#111d31;
    border:1px solid #243b5c;
    border-radius:14px;
    padding:16px;
    margin-bottom:13px;
}
.signal{
    text-align:center;
    font-size:48px;
    font-weight:bold;
    padding:25px 5px;
    border-radius:12px;
    background:#18253a;
}
.UP{color:#00e59b}
.DOWN{color:#ff526b}
.WAIT{color:#ffc857}
button{
    width:100%;
    padding:17px;
    background:#087ef5;
    color:white;
    font-size:18px;
    font-weight:bold;
    border:0;
    border-radius:12px;
    margin-top:12px;
}
button:disabled{opacity:.6}
.grid{
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:10px;
}
.stat{
    background:#0b1526;
    padding:13px;
    border-radius:10px;
}
.stat small{color:#8da6c5}
.stat strong{display:block;font-size:20px;margin-top:7px}
table{width:100%;border-collapse:collapse;font-size:13px}
td,th{
    padding:11px 5px;
    border-bottom:1px solid #26364d;
    text-align:left;
}
th{color:#8da6c5}
.note{font-size:12px;color:#9aabc2;line-height:1.6}
</style>
</head>

<body>

<header>
<h1>QUOTEX AI ULTRA</h1>
<div class="sub">100 SENSOR HYBRID • OTC • M1</div>
</header>

<div class="container">

<div class="card">
<div style="text-align:center;color:#9baec8">LATEST SIGNAL</div>
<div id="signal" class="signal WAIT">WAIT</div>
<div id="pair" style="text-align:center;margin-top:12px">
Waiting for market data
</div>
<button id="start" onclick="startScan()">⭐ START / GENERATE</button>
</div>

<div class="card">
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
<small>Ready Pairs</small>
<strong id="ready">0</strong>
</div>
<div class="stat">
<small>Ticks</small>
<strong id="ticks">0</strong>
</div>
</div>
</div>

<div class="card">
<h3>AI SENSOR ANALYSIS</h3>
<div class="grid">
<div class="stat">
<small>Sensor Count</small>
<strong>100</strong>
</div>
<div class="stat">
<small>Scanned Pairs</small>
<strong id="scanned">0</strong>
</div>
</div>
<p class="note" id="message">Waiting for real market data...</p>
</div>

<div class="card">
<h3>LIVE SIGNALS</h3>
<table>
<thead>
<tr><th>PAIR</th><th>SIGNAL</th><th>CONFIDENCE</th></tr>
</thead>
<tbody id="signals">
<tr><td colspan="3">No signal yet</td></tr>
</tbody>
</table>
</div>

<div class="card">
<h3>RECENT HISTORY</h3>
<div id="history" class="note">No history yet</div>
</div>

<div class="card">
<p class="note">
Signal-only dashboard. No automatic trading.
Confidence is a technical estimate, not a guarantee.
Only verified market feed data can generate signals.
</p>
</div>

</div>

<script>
async function refresh(){
    try{
        const r=await fetch('/api/state');
        const d=await r.json();

        document.getElementById('connection').textContent=d.connection;
        document.getElementById('pairs').textContent=d.pair_count;
        document.getElementById('candles').textContent=d.candles;
        document.getElementById('ready').textContent=d.ready;
        document.getElementById('ticks').textContent=d.ticks;
        document.getElementById('scanned').textContent=d.scanned;
        document.getElementById('message').textContent=d.message;

        const s=document.getElementById('signal');
        s.textContent=d.signal || 'WAIT';
        s.className='signal '+(d.signal || 'WAIT');

        if(d.latest && d.latest.length){
            document.getElementById('pair').textContent=
                d.latest[0].pair || '';
        }

        let html='';
        for(const x of (d.latest || [])){
            html+=`<tr>
            <td>${x.pair}</td>
            <td class="${x.signal}">${x.signal}</td>
            <td>${x.confidence}%</td>
            </tr>`;
        }
        document.getElementById('signals').innerHTML=
            html || '<tr><td colspan="3">Waiting for data</td></tr>';

        document.getElementById('history').textContent=
            (d.history || []).join(' | ') || 'No history yet';

    }catch(e){
        document.getElementById('message').textContent=
            'Dashboard connection error';
    }
}

async function startScan(){
    const b=document.getElementById('start');
    b.disabled=true;
    b.textContent='ANALYZING...';

    try{
        const r=await fetch('/api/scan',{method:'POST'});
        const d=await r.json();
        document.getElementById('message').textContent=d.message;
        await refresh();
    }catch(e){
        document.getElementById('message').textContent='Scan failed';
    }

    b.disabled=false;
    b.textContent='⭐ START / GENERATE';
}

refresh();
setInterval(refresh,3000);
</script>

</body>
</html>
"""


def get_candles_count():
    try:
        return int(store.count_candles())
    except Exception:
        return 0


def get_ticks_count():
    try:
        return int(store.count_ticks())
    except Exception:
        return 0


def get_assets():
    try:
        assets = store.get_assets()
        if assets:
            return list(assets)
    except Exception:
        pass
    return []


def run_scan():
    with lock:
        if state["busy"]:
            return False, "Scan already running"

        state["busy"] = True

    results = []

    try:
        assets = get_assets()

        if not assets:
            state["signal"] = "WAIT"
            state["message"] = "No real OTC market data available"
            return False, state["message"]

        assets = sorted(
            assets,
            key=lambda x: (0 if "AUDCHF" in x.upper() else 1, x)
        )

        for pair in assets:
            try:
                candles = store.get_candles(
                    pair,
                    PERIOD,
                    limit=120
                )

                if not candles or len(candles) < 5:
                    continue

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

                if confidence > 1:
                    confidence /= 100

                confidence = max(0, min(1, confidence))

                if confidence < 0.60:
                    continue

                results.append({
                    "pair": pair,
                    "signal": signal,
                    "confidence": round(confidence * 100, 1),
                })

            except Exception as e:
                log.warning("Scan error %s: %s", pair, e)

        results.sort(
            key=lambda x: (
                0 if "AUDCHF" in x["pair"].upper() else 1,
                -x["confidence"]
            )
        )

        with lock:
            state["latest"] = results
            state["scanned"] = len(assets)
            state["ready"] = len(results)

            if results:
                best = results[0]
                state["signal"] = best["signal"]
                state["message"] = (
                    "Real-feed technical signal generated"
                )
                state["history"].appendleft(
                    f'{best["pair"]} {best["signal"]} '
                    f'{best["confidence"]}%'
                )
            else:
                state["signal"] = "WAIT"
                state["message"] = (
                    "No signal passed the confidence filter"
                )

        return True, state["message"]

    except Exception as e:
        log.exception("Scan failed")
        state["message"] = str(e)
        return False, str(e)

    finally:
        with lock:
            state["busy"] = False


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


@app.route("/api/state")
def api_state():
    with lock:
        state["candles"] = get_candles_count()
        state["ticks"] = get_ticks_count()
        state["pair_count"] = len(get_assets())

        return jsonify({
            **state,
            "history": list(state["history"]),
        })


@app.route("/api/scan", methods=["POST"])
def api_scan():
    ok, message = run_scan()
    return jsonify({
        "ok": ok,
        "message": message,
    })


def feed_worker():
    global feed

    while True:
        try:
            log.info("Starting OTC market feed")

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
                state["candles"] = get_candles_count()
                state["ticks"] = get_ticks_count()
                state["pair_count"] = len(get_assets())

        except Exception as e:
            log.exception("Feed error: %s", e)
            state["connection"] = "ERROR"
            state["signal"] = "WAIT"
            state["message"] = "Market feed unavailable"

            time.sleep(15)


def background_scanner():
    while True:
        try:
            run_scan()
        except Exception:
            log.exception("Background scan error")

        time.sleep(SCAN_INTERVAL)


def main():
    threading.Thread(
        target=feed_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=background_scanner,
        daemon=True
    ).start()

    log.info("QUOTEX AI ULTRA STARTED ON PORT %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )


if __name__ == "__main__":
    main()
