#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed
import scan

# ---------------- CONFIG ----------------

PORT = int(os.getenv("PORT", "10000"))
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
PERIOD = 60
SCAN_INTERVAL = 5

MARKETS = [
    {
        "name": "AUDCHF",
        "aliases": ["AUDCHF", "AUD/CHF"],
    },
    {
        "name": "AUDCHF OTC",
        "aliases": ["AUDCHFOTC", "AUDCHF_OTC", "AUD/CHF OTC"],
    },
    {
        "name": "USD/BDT OTC",
        "aliases": ["USDBDTOTC", "USDBDT_OTC", "USD/BDT OTC"],
    },
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

app = Flask(__name__)

os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

store = CandleStore(DB_PATH)
feed = MultiFeed()

lock = threading.RLock()

state = {
    "connection": "STARTING",
    "feed_error": None,
    "last_update": None,
    "markets": {},
    "ticks": 0,
    "candles": 0,
    "assets": [],
}

for market in MARKETS:
    state["markets"][market["name"]] = {
        "signal": "WAIT",
        "confidence": 0,
        "candles": 0,
        "reason": "Waiting for live candles",
    }


# ---------------- HELPERS ----------------

def clean_symbol(value):
    return "".join(
        ch for ch in str(value).upper()
        if ch.isalnum()
    )


def find_asset(assets, aliases):
    wanted = {clean_symbol(x) for x in aliases}

    for asset in assets:
        if clean_symbol(asset) in wanted:
            return asset

    return None


def get_candle_rows(symbol):
    try:
        candles = store.get_candles(
            symbol,
            limit=120,
            period=PERIOD
        )
    except TypeError:
        try:
            candles = store.get_candles(
                symbol,
                limit=120
            )
        except Exception:
            logging.exception("Candle read failed: %s", symbol)
            return []
    except Exception:
        logging.exception("Candle read failed: %s", symbol)
        return []

    rows = []

    for candle in candles or []:
        try:
            if isinstance(candle, dict):
                timestamp = candle.get(
                    "timestamp",
                    candle.get("time", candle.get("ts", 0))
                )
                open_price = candle.get("open", candle.get("o"))
                high = candle.get("high", candle.get("h"))
                low = candle.get("low", candle.get("l"))
                close = candle.get("close", candle.get("c"))
            else:
                timestamp, open_price, high, low, close = candle[:5]

            if None in (open_price, high, low, close):
                continue

            rows.append([
                timestamp,
                float(open_price),
                float(high),
                float(low),
                float(close),
            ])
        except (ValueError, TypeError, IndexError):
            continue

    return rows


def analyze_market(symbol):
    rows = get_candle_rows(symbol)

    if len(rows) < 60:
        return {
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(rows),
            "reason": f"Need 60 candles; received {len(rows)}",
        }

    try:
        result = scan.analyze(rows)

        if isinstance(result, str):
            signal = result.upper()
            confidence = 0
            reason = "Scan engine result"
        elif isinstance(result, dict):
            signal = str(
                result.get("signal", result.get("direction",
                result.get("type", "WAIT")))
            ).upper()

            confidence = result.get(
                "confidence",
                result.get("score", 0)
            )

            reason = result.get(
                "reason",
                result.get("message", "Technical analysis")
            )
        else:
            signal = "WAIT"
            confidence = 0
            reason = "Unknown scan result"

        if "UP" in signal or "CALL" in signal:
            signal = "UP"
        elif "DOWN" in signal or "PUT" in signal:
            signal = "DOWN"
        else:
            signal = "WAIT"

        try:
            confidence = float(confidence)
            if confidence <= 1:
                confidence *= 100
        except (ValueError, TypeError):
            confidence = 0

        return {
            "signal": signal,
            "confidence": round(min(100, max(0, confidence)), 1),
            "candles": len(rows),
            "reason": str(reason),
        }

    except Exception as exc:
        logging.exception("Analysis failed for %s", symbol)
        return {
            "signal": "WAIT",
            "confidence": 0,
            "candles": len(rows),
            "reason": "Analysis error: " + str(exc)[:120],
        }


# ---------------- FEED ----------------

def start_feed():
    try:
        logging.info("Starting MarketQX feed...")
        feed.start(store=store)
        logging.info("MarketQX feed start requested")
    except Exception as exc:
        logging.exception("Feed start failed")
        with lock:
            state["connection"] = "ERROR"
            state["feed_error"] = str(exc)


def feed_monitor():
    while True:
        try:
            status = feed.get_status()

            with lock:
                state["connection"] = (
                    "CONNECTED"
                    if status.get("connected")
                    else "DISCONNECTED"
                )

                state["feed_error"] = status.get("error")

                state["ticks"] = store.get_tick_count()
                state["candles"] = store.get_candle_count()
                state["assets"] = store.get_assets()

        except Exception as exc:
            logging.exception("Feed monitor error")
            with lock:
                state["connection"] = "ERROR"
                state["feed_error"] = str(exc)

        time.sleep(5)


def generate_signals():
    while True:
        try:
            assets = store.get_assets() or []

            for market in MARKETS:
                symbol = find_asset(
                    assets,
                    market["aliases"]
                )

                if not symbol:
                    result = {
                        "signal": "WAIT",
                        "confidence": 0,
                        "candles": 0,
                        "reason": "Exact market symbol not found in feed",
                    }
                else:
                    result = analyze_market(symbol)

                with lock:
                    state["markets"][market["name"]] = result

            with lock:
                state["last_update"] = int(time.time())

        except Exception:
            logging.exception("Signal generation error")

        time.sleep(SCAN_INTERVAL)


# ---------------- API ----------------

@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/api/state")
def api_state():
    with lock:
        return jsonify(state)


@app.route("/api/generate", methods=["GET", "POST"])
def api_generate():
    assets = store.get_assets() or []
    output = {}

    for market in MARKETS:
        symbol = find_asset(assets, market["aliases"])

        if not symbol:
            result = {
                "signal": "WAIT",
                "confidence": 0,
                "candles": 0,
                "reason": "Market not found in live feed",
            }
        else:
            result = analyze_market(symbol)

        output[market["name"]] = result

    with lock:
        state["markets"] = output
        state["last_update"] = int(time.time())

    return jsonify({
        "success": True,
        "connection": state["connection"],
        "results": output,
    })


# ---------------- DASHBOARD UI ----------------

HTML = """
<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QUOTEX LIVE AI DASHBOARD</title>

<style>
*{box-sizing:border-box}
body{
    margin:0;
    background:#07111f;
    color:#fff;
    font-family:Arial,sans-serif;
    padding:15px;
}
.container{max-width:850px;margin:auto}
h1{text-align:center;color:#36d9ff;font-size:25px}
.subtitle{text-align:center;color:#9aafc5}
.status{
    background:#122238;
    padding:14px;
    border-radius:12px;
    margin:15px 0;
    display:flex;
    justify-content:space-between;
    flex-wrap:wrap;
    gap:10px;
}
.card{
    background:#122238;
    border:1px solid #263c56;
    padding:18px;
    margin:13px 0;
    border-radius:15px;
}
.pair{font-size:19px;font-weight:bold;color:#d7eaff}
.signal{
    font-size:39px;
    font-weight:bold;
    text-align:center;
    margin:16px 0;
}
.UP{color:#00e69a}
.DOWN{color:#ff536b}
.WAIT{color:#ffc857}
.info{text-align:center;color:#a9bdd2;font-size:13px}
button{
    width:100%;
    padding:17px;
    background:#087fdb;
    border:0;
    color:white;
    font-weight:bold;
    font-size:18px;
    border-radius:12px;
    margin:12px 0;
}
button:disabled{opacity:.5}
.small{font-size:12px;color:#93a9c0}
.footer{text-align:center;color:#8298ad;font-size:12px;margin-top:22px}
</style>
</head>

<body>
<div class="container">

<h1>QUOTEX LIVE AI</h1>
<div class="subtitle">3 MARKET • M1 • SIGNAL ONLY</div>

<div class="status">
    <div>Feed: <b id="connection">Checking...</b></div>
    <div>Ticks: <b id="ticks">0</b></div>
    <div>Candles: <b id="candles">0</b></div>
</div>

<button id="start" onclick="generate()">⭐ START / GENERATE SIGNAL</button>

<div id="markets"></div>

<div class="footer">
    1-minute analysis • No automatic trading<br>
    Signals are not guaranteed. Verify live data before trading.
</div>

</div>

<script>
const names = ["AUDCHF","AUDCHF OTC","USD/BDT OTC"];

function draw(data){
    document.getElementById("connection").textContent =
        data.connection || "UNKNOWN";

    document.getElementById("ticks").textContent =
        data.ticks ?? 0;

    document.getElementById("candles").textContent =
        data.candles ?? 0;

    const box = document.getElementById("markets");
    box.innerHTML = "";

    names.forEach(name=>{
        const item = (data.markets || {})[name] || {};
        const signal = item.signal || "WAIT";

        const card = document.createElement("div");
        card.className = "card";

        const title = document.createElement("div");
        title.className = "pair";
        title.textContent = name;

        const value = document.createElement("div");
        value.className = "signal " + signal;
        value.textContent = signal;

        const info = document.createElement("div");
        info.className = "info";
        info.textContent =
            "Confidence: " + (item.confidence ?? 0) + "%";

        const count = document.createElement("div");
        count.className = "info";
        count.textContent =
            "Candles: " + (item.candles ?? 0);

        const reason = document.createElement("div");
        reason.className = "small";
        reason.style.textAlign = "center";
        reason.style.marginTop = "9px";
        reason.textContent = item.reason || "";

        card.append(title,value,info,count,reason);
        box.appendChild(card);
    });
}

async function refresh(){
    try{
        const response = await fetch("/api/state");
        const data = await response.json();
        draw(data);
    }catch(e){
        document.getElementById("connection").textContent =
            "SERVER ERROR";
    }
}

async function generate(){
    const button = document.getElementById("start");
    button.disabled = true;
    button.textContent = "ANALYZING...";

    try{
        const response = await fetch("/api/generate",{
            method:"POST"
        });
        const data = await response.json();

        if(data.results){
            const current = await fetch("/api/state");
            draw(await current.json());
        }
    }catch(e){
        alert("Server connection failed");
    }

    button.disabled = false;
    button.textContent = "⭐ START / GENERATE SIGNAL";
}

refresh();
setInterval(refresh,3000);
</script>
</body>
</html>
"""


# ---------------- START SERVER ----------------

threading.Thread(
    target=start_feed,
    daemon=True
).start()

threading.Thread(
    target=feed_monitor,
    daemon=True
).start()

threading.Thread(
    target=generate_signals,
    daemon=True
).start()


if __name__ == "__main__":
    logging.info("QUOTEX LIVE DASHBOARD STARTED ON PORT %s", PORT)
    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )