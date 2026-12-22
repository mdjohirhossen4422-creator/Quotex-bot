#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import json
import logging
import threading
import traceback
import inspect

from flask import Flask, jsonify, request, Response

from candle_store import CandleStore, MultiFeed

# ---------------- CONFIG ----------------

PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
RETRY_SECONDS = 10
MIN_CANDLES = 8

MARKETS = [
    {"id": "AUDCHF", "name": "AUDCHF", "aliases": ["AUDCHF"]},
    {"id": "AUDCHF_OTC", "name": "AUDCHF OTC",
     "aliases": ["AUDCHF_OTC", "AUDCHF-OTC"]},
    {"id": "USDBDT_OTC", "name": "USD/BDT OTC",
     "aliases": ["USDBDT_OTC", "USD_BDT_OTC", "USDBDT-OTC"]}
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QX-DASHBOARD")

app = Flask(__name__)

lock = threading.RLock()
store = CandleStore()

feed = None
feed_thread = None
running = True
last_error = None
last_scan = 0
signals = {}
history = []
feed_attempts = 0


def normalize(value):
    return "".join(
        c for c in str(value).upper() if c.isalnum()
    )


def get_feed_assets(obj):
    if obj is None:
        return []

    assets = getattr(obj, "assets", [])

    if callable(assets):
        assets = assets()

    if isinstance(assets, dict):
        return list(assets.keys())

    if isinstance(assets, (list, tuple, set)):
        return list(assets)

    return []


def find_market_asset(market, available):
    aliases = [normalize(x) for x in market["aliases"]]

    for asset in available:
        if normalize(asset) in aliases:
            return asset

    return None


def feed_status():
    global feed

    if feed is None:
        return {"connected": False, "error": "Feed not initialized"}

    try:
        result = feed.status()

        if isinstance(result, dict):
            return result

        return {"connected": bool(result)}

    except Exception:
        return {"connected": False, "error": traceback.format_exc()}


def create_feed():
    global feed

    log.info("Creating MarketQX feed")

    try:
        feed = MultiFeed(
            assets=None,
            periods=[PERIOD],
            store=store,
            wait_instruments=75,
            verbose=True
        )
    except TypeError:
        feed = MultiFeed(
            assets=None,
            periods=[PERIOD],
            store=store
        )

    log.info("Feed object created")

    connect = getattr(feed, "connect", None)

    if callable(connect):
        try:
            sig = inspect.signature(connect)
            if "wait_instruments" in sig.parameters:
                connect(wait_instruments=75)
            else:
                connect()
        except (ValueError, TypeError):
            connect()

    log.info("Feed connect method returned")


def feed_worker():
    global feed, last_error, feed_attempts

    while running:
        try:
            feed_attempts += 1
            log.info("FEED LOOP START attempt=%s", feed_attempts)

            create_feed()

            available = get_feed_assets(feed)

            if not available:
                available = store.get_assets()

            log.info("DISCOVERED PAIRS: %s", available)

            if not available:
                raise RuntimeError(
                    "No instruments received from feed"
                )

            selected = {}

            for market in MARKETS:
                asset = find_market_asset(market, available)

                if asset:
                    selected[market["id"]] = asset
                    log.info(
                        "MARKET FOUND: %s -> %s",
                        market["name"], asset
                    )
                else:
                    log.warning(
                        "MARKET NOT FOUND: %s",
                        market["name"]
                    )

            if hasattr(feed, "follow"):
                for asset in selected.values():
                    try:
                        feed.follow(asset)
                    except Exception:
                        log.exception("SUBSCRIBE FAILED: %s", asset)

            if not selected:
                raise RuntimeError(
                    "None of the three requested markets were found"
                )

            with lock:
                last_error = None

            # Monitor live connection
            while running:
                time.sleep(5)

                status = feed_status()
                connected = status.get(
                    "connected",
                    status.get("connection") == "CONNECTED"
                )

                if not connected:
                    raise RuntimeError(
                        "Feed disconnected: " + str(status)
                    )

                log.info(
                    "FEED OK pairs=%s ticks=%s candles=%s",
                    status.get("pairs", status.get("pair_count", 0)),
                    status.get("ticks", 0),
                    status.get("candles", 0)
                )

        except Exception as exc:
            error = traceback.format_exc()

            with lock:
                last_error = error

            log.error("FEED LOOP FULL ERROR:\n%s", error)

            try:
                if feed and hasattr(feed, "close"):
                    feed.close()
            except Exception:
                log.exception("Feed close failed")

            feed = None
            time.sleep(RETRY_SECONDS)


def get_market_candles(asset, limit=100):
    if not asset:
        return []

    try:
        return store.get_candles(
            asset,
            period=PERIOD,
            limit=limit
        ) or []
    except Exception:
        log.exception("CANDLE READ ERROR: %s", asset)
        return []


def analyze_market(asset):
    candles = get_market_candles(asset, 100)

    if len(candles) < MIN_CANDLES:
        return {
            "signal": "WAIT",
            "reason": "Not enough candles",
            "candles": len(candles),
            "confidence": 0
        }

    try:
        closes = [float(row[2]) for row in candles[-8:]]

        if len(closes) < 8:
            raise ValueError("Incomplete candle data")

        changes = [
            closes[i] - closes[i - 1]
            for i in range(1, len(closes))
        ]

        ups = sum(1 for x in changes if x > 0)
        downs = sum(1 for x in changes if x < 0)

        if ups >= 5:
            direction = "UP"
            confidence = round(ups / 7 * 100, 1)
        elif downs >= 5:
            direction = "DOWN"
            confidence = round(downs / 7 * 100, 1)
        else:
            direction = "WAIT"
            confidence = 0

        return {
            "signal": direction,
            "reason": "8-candle direction analysis",
            "candles": len(candles),
            "confidence": confidence,
            "last_price": closes[-1]
        }

    except Exception:
        log.exception("ANALYSIS ERROR")
        return {
            "signal": "WAIT",
            "reason": "Analysis error",
            "candles": len(candles),
            "confidence": 0
        }


def generate_signals():
    global signals, history, last_scan

    available = get_feed_assets(feed) if feed else []
    if not available:
        available = store.get_assets()

    result = {}

    for market in MARKETS:
        asset = find_market_asset(market, available)

        if not asset:
            result[market["id"]] = {
                "name": market["name"],
                "asset": None,
                "signal": "WAIT",
                "reason": "Market unavailable",
                "candles": 0,
                "confidence": 0
            }
            continue

        analysis = analyze_market(asset)
        analysis["name"] = market["name"]
        analysis["asset"] = str(asset)
        result[market["id"]] = analysis

    with lock:
        signals = result
        last_scan = time.time()

        history.insert(0, {
            "time": int(last_scan),
            "signals": result.copy()
        })
        history = history[:100]

    return result


# ---------------- API ----------------

@app.route("/")
def home():
    return Response(HTML, mimetype="text/html")


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "QX QUANT THREE MARKET",
        "port": PORT
    })


@app.route("/api/state")
def state():
    status = feed_status()
    available = get_feed_assets(feed) if feed else []

    try:
        available_store = store.get_assets()
    except Exception:
        available_store = []

    market_data = []

    for market in MARKETS:
        asset = find_market_asset(market, available)
        if not asset:
            asset = find_market_asset(market, available_store)

        candles = get_market_candles(asset, 100) if asset else []

        market_data.append({
            "name": market["name"],
            "asset": asset,
            "candles": len(candles),
            "tick_available": bool(asset and candles),
            "signal": signals.get(
                market["id"], {}
            ).get("signal", "WAIT")
        })

    return jsonify({
        "connection": (
            "CONNECTED"
            if status.get("connected") or
               status.get("connection") == "CONNECTED"
            else "DISCONNECTED"
        ),
        "feed": status,
        "markets": market_data,
        "pair_count": len(available),
        "store_pairs": len(available_store),
        "last_scan": last_scan,
        "signals": signals,
        "history": history[:20],
        "feed_attempts": feed_attempts,
        "feed_error": last_error
    })


@app.route("/api/candles")
def candles_api():
    pair = request.args.get("pair", "AUDCHF")
    limit = min(int(request.args.get("limit", 100)), 500)

    available = get_feed_assets(feed) if feed else []
    if not available:
        available = store.get_assets()

    asset = next(
        (x for x in available if normalize(x) == normalize(pair)),
        None
    )

    if not asset:
        return jsonify({
            "error": "Pair not found",
            "pair": pair,
            "available": available
        }), 404

    return jsonify({
        "pair": asset,
        "candles": get_market_candles(asset, limit)
    })


@app.route("/api/start", methods=["POST"])
@app.route("/api/generate", methods=["POST"])
def start_scan():
    return jsonify({
        "ok": True,
        "signals": generate_signals()
    })


@app.route("/api/stop", methods=["POST"])
def stop_scan():
    return jsonify({
        "ok": True,
        "message": "Signal generation stopped"
    })


@app.route("/api/telegram-test", methods=["POST"])
def telegram_test():
    return jsonify({
        "ok": False,
        "message": "Telegram sender is not configured in this dashboard"
    }), 400


# ---------------- DASHBOARD UI ----------------

HTML = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT THREE MARKET</title>
<style>
body {
  background:#09111f;color:#fff;
  font-family:Arial;margin:0;padding:15px
}
h2 {text-align:center;color:#56d6ff}
.status {
  background:#15243a;padding:13px;
  border-radius:12px;margin-bottom:15px
}
.card {
  background:#142238;border:1px solid #263c59;
  border-radius:15px;padding:18px;margin:12px 0;
  text-align:center
}
.pair {font-size:19px;font-weight:bold;color:#fff}
.signal {font-size:38px;font-weight:bold;margin:14px}
.UP {color:#21e58c}
.DOWN {color:#ff536b}
.WAIT {color:#ffc857}
button {
  background:#087de0;color:white;border:0;
  padding:16px;width:100%;border-radius:12px;
  font-size:19px;font-weight:bold;margin:10px 0
}
.small {color:#a8bad2;font-size:13px}
#error {white-space:pre-wrap;color:#ff8795;font-size:12px}
</style>
</head>
<body>
<h2>QUOTEX 3 MARKET AI</h2>
<div class="status">
  Connection: <b id="connection">CHECKING</b><br>
  Available pairs: <b id="pairs">0</b><br>
  Feed ticks: <b id="ticks">0</b><br>
  Feed candles: <b id="candles">0</b>
</div>

<button onclick="generate()">⭐ START / GENERATE SIGNAL</button>
<div id="markets"></div>

<h3>Feed Error</h3>
<div id="error">No error information</div>

<script>
async function refresh(){
 try{
  let r=await fetch('/api/state');
  let d=await r.json();

  document.getElementById('connection').innerText=d.connection;
  document.getElementById('pairs').innerText=d.pair_count;

  document.getElementById('ticks').innerText=
    d.feed.ticks ?? 0;
  document.getElementById('candles').innerText=
    d.feed.candles ?? 0;

  document.getElementById('error').innerText=
    d.feed_error || d.feed.error || 'No feed error';

  let html='';
  for(let m of d.markets){
    let s=d.signals[m.name] || {};
    let signal=m.signal || 'WAIT';

    html+=`
    <div class="card">
      <div class="pair">${m.name}</div>
      <div class="signal ${signal}">${signal}</div>
      <div class="small">Pair: ${m.asset || 'NOT FOUND'}</div>
      <div class="small">Candles: ${m.candles}</div>
      <div class="small">Confidence: ${s.confidence ?? 0}%</div>
    </div>`;
  }
  document.getElementById('markets').innerHTML=html;

 }catch(e){
  document.getElementById('error').innerText=e.toString();
 }
}

async function generate(){
 let b=event.target;
 b.disabled=true;
 b.innerText='ANALYZING...';
 try{
  let r=await fetch('/api/generate',{method:'POST'});
  let d=await r.json();
  if(!d.ok) alert('Signal generation failed');
  refresh();
 }catch(e){
  alert(e.toString());
 }finally{
  b.disabled=false;
  b.innerText='⭐ START / GENERATE SIGNAL';
 }
}

refresh();
setInterval(refresh,3000);
</script>
</body>
</html>
"""


# ---------------- START ----------------

if __name__ == "__main__":
    log.info("QX QUANT THREE MARKET STARTING")

    feed_thread = threading.Thread(
        target=feed_worker,
        daemon=True
    )
    feed_thread.start()

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        threaded=True,
        use_reloader=False
    )