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
MIN_CANDLES = 8
SCAN_INTERVAL = 5
MIN_CONFIDENCE = 58
FRESH_SECONDS = 90

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s: %(message)s"
)
log = logging.getLogger("AUDCHF_OTC")

app = Flask(__name__)
store = CandleStore()

lock = threading.RLock()
feed = None

state = {
    "connection": "STARTING",
    "provider": "Waiting for AUDCHF OTC feed",
    "pair": "AUDCHF OTC",
    "busy": False,
    "signal": "WAIT",
    "confidence": 0,
    "agreement": 0,
    "candles": 0,
    "completed_candles": 0,
    "ticks": 0,
    "ready": 0,
    "scanned": 0,
    "latest": [],
    "history": deque(maxlen=20),
    "message": "Waiting for real AUDCHF OTC live data",
    "feed_error": None
}


HTML = r"""
<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>AUDCHF OTC QX QUANT</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;background:#080e1b;color:white;
 font-family:Arial,sans-serif
}
header{
 background:#101c31;text-align:center;padding:20px
}
h1{color:#32c8ff;margin:0}
main{max-width:700px;margin:auto;padding:14px}
.card{
 background:#111e33;border:1px solid #253b5c;
 border-radius:15px;padding:16px;margin-bottom:14px
}
.signal{
 text-align:center;font-size:55px;font-weight:bold;
 padding:25px;background:#192a40;border-radius:12px;
 color:#ffc857
}
.UP{color:#00e5a0!important}
.DOWN{color:#ff536b!important}
.WAIT{color:#ffc857!important}
button{
 width:100%;padding:17px;border:0;border-radius:12px;
 color:white;font-size:18px;background:#087ef5;
 margin-top:14px
}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.stat{background:#0b172a;padding:13px;border-radius:10px}
small{color:#8da6c5}
strong{display:block;font-size:20px;margin-top:6px}
.note{font-size:12px;color:#95abc8;line-height:1.7}
.bar{height:10px;background:#263750;border-radius:10px;overflow:hidden}
.bar span{display:block;height:100%;width:0;background:#08c995}
</style>
</head>
<body>
<header>
<h1>QUOTEX AI ULTRA</h1>
<p>AUDCHF OTC • M1 • 8 CANDLE ENGINE</p>
<p id="connection">STARTING</p>
</header>

<main>
<section class="card">
<div class="note">SELECTED MARKET</div>
<h2 style="text-align:center">AUDCHF OTC</h2>
<div id="signal" class="signal WAIT">WAIT</div>
<p id="message" class="note">Waiting for live OTC data</p>
<button id="start" onclick="startBot()">⭐ START / GENERATE</button>
</section>

<section class="card">
<h3>LIVE MARKET STATUS</h3>
<div class="grid">
<div class="stat"><small>Market</small><strong>AUDCHF OTC</strong></div>
<div class="stat"><small>Timeframe</small><strong>M1</strong></div>
<div class="stat"><small>Live ticks</small><strong id="ticks">0</strong></div>
<div class="stat"><small>Saved candles</small><strong id="candles">0</strong></div>
<div class="stat"><small>Completed candles</small><strong id="completed">0 / 8</strong></div>
<div class="stat"><small>Fresh feed</small><strong id="fresh">NO</strong></div>
</div>
</section>

<section class="card">
<h3>8 CANDLE ANALYSIS</h3>
<div id="count">0 / 8</div>
<div class="bar"><span id="bar"></span></div>
<p id="details" class="note">Waiting for AUDCHF OTC candles</p>
</section>

<section class="card">
<h3>SIGNAL DETAILS</h3>
<div class="grid">
<div class="stat"><small>Confidence score</small><strong id="confidence">--</strong></div>
<div class="stat"><small>Agreement</small><strong id="agreement">--</strong></div>
</div>
</section>

<section class="card">
<h3>RECENT SIGNAL HISTORY</h3>
<p id="history" class="note">No signals yet</p>
</section>

<section class="card note">
SIGNAL ONLY • NO AUTO TRADING.<br>
Only genuine AUDCHF OTC data is accepted.
Normal Forex AUDCHF and AUDCAD are rejected.
Confidence is a technical score, not a guarantee.
</section>
</main>

<script>
const $ = id => document.getElementById(id);

async function refresh(){
 try{
  const r = await fetch('/api/state',{cache:'no-store'});
  const d = await r.json();

  $('connection').textContent =
    d.connection + ' • ' + d.provider;

  $('signal').textContent = d.signal || 'WAIT';
  $('signal').className = 'signal ' + (d.signal || 'WAIT');

  $('message').textContent = d.message || '';
  $('details').textContent = d.feed_error || d.message || '';

  $('ticks').textContent = d.ticks;
  $('candles').textContent = d.candles;
  $('completed').textContent = d.completed_candles + ' / 8';
  $('count').textContent = d.completed_candles + ' / 8';
  $('fresh').textContent = d.fresh ? 'YES' : 'NO';

  $('bar').style.width =
    (d.completed_candles / 8 * 100) + '%';

  $('confidence').textContent =
    d.confidence ? d.confidence + '%' : '--';

  $('agreement').textContent =
    d.agreement ? d.agreement : '--';

  $('history').textContent =
    (d.history || []).join(' | ') || 'No signals yet';

 }catch(e){
  $('message').textContent = 'Dashboard error: ' + e.message;
 }
}

async function startBot(){
 const b = $('start');
 b.disabled = true;
 b.textContent = 'CHECKING...';

 try{
  const r = await fetch('/api/start',{method:'POST'});
  const d = await r.json();
  $('message').textContent = d.message;
  await fetch('/api/scan',{method:'POST'});
  await refresh();
 }catch(e){
  $('message').textContent = e.message;
 }finally{
  b.disabled = false;
  b.textContent = '⭐ START / GENERATE';
 }
}

refresh();
setInterval(refresh,2500);
</script>
</body>
</html>
"""


def normalize_symbol(value):
    return "".join(
        ch for ch in str(value).upper()
        if ch.isalnum()
    )


def find_audchf_otc(assets):
    for pair in assets:
        if normalize_symbol(pair) == "AUDCHFOTC":
            return pair
    return None


def get_fresh_tick(pair, feed_status):
    if not pair:
        return False

    last_ticks = feed_status.get("last_tick", {})
    if not isinstance(last_ticks, dict):
        return False

    now = time.time()

    for symbol, stamp in last_ticks.items():
        if normalize_symbol(symbol) != normalize_symbol(pair):
            continue

        try:
            stamp = float(stamp)
            if stamp > 100000000000:
                stamp /= 1000

            return 0 <= now - stamp <= FRESH_SECONDS
        except (TypeError, ValueError):
            return False

    return False


def run_scan():
    with lock:
        if state["busy"]:
            return False, "Scan already running"
        state["busy"] = True

    try:
        fs = feed.status() if feed else {}
        assets = store.assets()
        pair = find_audchf_otc(assets)

        if not pair:
            with lock:
                state.update({
                    "signal": "WAIT",
                    "confidence": 0,
                    "agreement": 0,
                    "candles": 0,
                    "completed_candles": 0,
                    "ticks": 0,
                    "ready": 0,
                    "scanned": len(assets),
                    "latest": [],
                    "message": (
                        "WAIT — AUDCHF OTC LIVE DATA NOT FOUND. "
                        "Other Forex pairs are rejected."
                    ),
                    "provider": fs.get("provider", "No OTC feed")
                })
            return False, state["message"]

        fresh = get_fresh_tick(pair, fs)

        if not fresh:
            with lock:
                state.update({
                    "signal": "WAIT",
                    "confidence": 0,
                    "agreement": 0,
                    "candles": 0,
                    "completed_candles": 0,
                    "ticks": 0,
                    "ready": 0,
                    "latest": [],
                    "message": "WAIT — AUDCHF OTC live tick is not fresh"
                })
            return False, state["message"]

        rows = store.get_candles(
            pair, PERIOD, 120, True
        )

        count = len(rows)

        if count < MIN_CANDLES:
            with lock:
                state.update({
                    "signal": "WAIT",
                    "confidence": 0,
                    "agreement": 0,
                    "candles": count,
                    "completed_candles": min(count, 8),
                    "ticks": fs.get("ticks_received", 0),
                    "ready": 0,
                    "latest": [],
                    "message": (
                        "WAIT — collecting completed AUDCHF OTC "
                        f"M1 candles: {count}/8"
                    )
                })
            return False, state["message"]

        item = analyze_pair(
            pair,
            store,
            period=PERIOD
        )

        signal = str(item.get("signal", "WAIT")).upper()
        confidence = float(item.get("confidence", 0) or 0)

        if signal not in ("UP", "DOWN") or confidence < MIN_CONFIDENCE:
            signal = "WAIT"

        agreement = item.get("agreement", 0) or 0

        with lock:
            state.update({
                "signal": signal,
                "confidence": round(confidence, 1) if signal != "WAIT" else 0,
                "agreement": round(float(agreement), 1),
                "candles": count,
                "completed_candles": 8,
                "ticks": fs.get("ticks_received", 0),
                "ready": 1,
                "scanned": 1,
                "latest": [item],
                "provider": fs.get("provider", "Unknown"),
                "message": item.get("note", "Analysis complete")
            })

            if signal in ("UP", "DOWN"):
                state["history"].appendleft(
                    f"AUDCHF OTC {signal} {confidence:.1f}%"
                )

        return True, state["message"]

    except Exception as exc:
        log.exception("AUDCHF scan error")
        with lock:
            state.update({
                "signal": "WAIT",
                "message": "Scan error: " + str(exc)[:150]
            })
        return False, state["message"]

    finally:
        with lock:
            state["busy"] = False


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify(status="ok", market="AUDCHF OTC")


@app.route("/api/state")
def api_state():
    fs = feed.status() if feed else {}
    assets = store.assets()
    pair = find_audchf_otc(assets)
    fresh = get_fresh_tick(pair, fs)

    with lock:
        payload = dict(state)
        payload["history"] = list(state["history"])
        payload["server_time"] = int(time.time())
        payload["fresh"] = fresh
        payload["feed"] = fs

        if not pair:
            payload["connection"] = "OTC DATA NOT FOUND"
        else:
            payload["connection"] = (
                "CONNECTED" if fresh else "NO FRESH OTC TICK"
            )

        return jsonify(payload)


@app.route("/api/start", methods=["POST"])
def api_start():
    if not feed:
        return jsonify(
            ok=False,
            message="Feed is starting; retry shortly"
        ), 503

    try:
        feed.start(store)
        return jsonify(
            ok=True,
            message="AUDCHF OTC feed check requested"
        )
    except Exception as exc:
        return jsonify(ok=False, message=str(exc)), 503


@app.route("/api/scan", methods=["POST"])
def api_scan():
    ok, message = run_scan()
    return jsonify(ok=ok, message=message)


def feed_worker():
    global feed

    while True:
        try:
            feed = MultiFeed(
                assets=[],
                periods=[PERIOD]
            )
            feed.start(store)

            log.info("Feed started; accepting AUDCHF OTC only")

            while True:
                fs = feed.status()
                with lock:
                    state["feed_error"] = fs.get("last_error")
                time.sleep(3)

        except Exception as exc:
            log.exception("Feed worker failed")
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

    log.info("AUDCHF OTC dashboard starting on %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )


if __name__ == "__main__":
    main()