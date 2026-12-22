#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import logging
import threading

from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed
import scan


# ================= CONFIG =================

PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 3
FEED_RETRY = 15

MARKETS = {
    "AUDCHF": ["AUDCHF"],
    "AUDCHF OTC": ["AUDCHF_OTC", "AUDCHF-OTC"],
    "USD/BDT OTC": ["USDBDT_OTC", "USDBDT-OTC", "USD_BDT_OTC"],
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QX_QUANT")

app = Flask(__name__)
store = CandleStore(os.environ.get("CANDLE_DB", "data/candles.db"))

lock = threading.RLock()
running = True
current_feed = None

state = {
    "connection": "STARTING",
    "feed_error": None,
    "engine": "QX QUANT M1 SCANNER",
    "timeframe": "M1",
    "ticks": 0,
    "candles": 0,
    "last_update": None,
    "markets": {}
}


# ================= HELPERS =================

def normalize_symbol(value):
    return "".join(
        ch for ch in str(value).upper()
        if ch.isalnum()
    )


def match_market(available, aliases):
    wanted = {normalize_symbol(x) for x in aliases}

    for item in available:
        if isinstance(item, dict):
            item = (
                item.get("symbol")
                or item.get("name")
                or item.get("asset")
                or ""
            )

        if normalize_symbol(item) in wanted:
            return str(item)

    return None


def get_stats():
    return {
        "ticks": store.get_tick_count(),
        "candles": store.get_candle_count()
    }


def get_closed_candles(symbol):
    rows = store.get_candles(
        symbol,
        limit=120,
        period=PERIOD
    )

    now = int(time.time())
    result = []

    for row in rows:
        try:
            ts = int(row["timestamp"])

            # চলমান candle বাদ; শুধু সম্পূর্ণ candle
            if ts + PERIOD > now:
                continue

            result.append([
                ts,
                float(row["open"]),
                float(row["high"]),
                float(row["low"]),
                float(row["close"])
            ])
        except (KeyError, TypeError, ValueError):
            continue

    return result


def analyze_market(symbol):
    if not symbol:
        return {
            "signal": "WAIT",
            "status": "WAIT",
            "confidence": 0,
            "candles": 0,
            "reason": "Market not found in received data"
        }

    rows = get_closed_candles(symbol)

    result = scan.analyze(rows)

    result["candles"] = len(rows)
    result["symbol"] = symbol

    return result


def update_market_state():
    available = store.get_assets()
    stats = get_stats()

    with lock:
        state["ticks"] = stats["ticks"]
        state["candles"] = stats["candles"]
        state["last_update"] = int(time.time())

        for label, aliases in MARKETS.items():
            symbol = match_market(available, aliases)

            if symbol:
                result = analyze_market(symbol)
            else:
                result = {
                    "signal": "WAIT",
                    "status": "WAIT",
                    "confidence": 0,
                    "candles": 0,
                    "reason": "Waiting for matching live feed symbol",
                    "symbol": None
                }

            state["markets"][label] = result


# ================= FEED WORKER =================

def feed_worker():
    global current_feed

    while running:
        feed = None

        try:
            log.info("Starting MarketQX feed")

            feed = MultiFeed(
                assets=None,
                periods=[PERIOD],
                wait_instruments=75,
                verbose=True,
                store=store
            )

            current_feed = feed

            # Current MultiFeed supports start(), not connect()
            feed.start(store=store)

            log.info("Feed worker started")

            while running:
                status = feed.get_status()

                with lock:
                    if status.get("connected"):
                        state["connection"] = "CONNECTED"
                        state["feed_error"] = None
                    else:
                        state["connection"] = "DISCONNECTED"
                        state["feed_error"] = status.get("error")

                update_market_state()
                time.sleep(SCAN_INTERVAL)

        except Exception as exc:
            log.exception("FEED WORKER ERROR")

            with lock:
                state["connection"] = "ERROR"
                state["feed_error"] = str(exc)

            time.sleep(FEED_RETRY)

        finally:
            if feed:
                try:
                    feed.stop()
                except Exception:
                    log.exception("Feed stop error")

            current_feed = None


# ================= API =================

@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({
        "status": "ok",
        "engine": state["engine"]
    })


@app.route("/api/state")
def api_state():
    update_market_state()

    with lock:
        return jsonify({
            **state,
            "markets": {
                key: dict(value)
                for key, value in state["markets"].items()
            }
        })


@app.route("/api/generate")
def api_generate():
    update_market_state()

    with lock:
        results = {
            key: dict(value)
            for key, value in state["markets"].items()
        }

    return jsonify({
        "results": results,
        "time": int(time.time()),
        "connection": state["connection"]
    })


# ================= DASHBOARD =================

HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT</title>

<style>
*{box-sizing:border-box}
body{
 margin:0;padding:15px;background:#08111f;color:white;
 font-family:Arial,sans-serif
}
h2{text-align:center;color:#35d6ff}
.sub{text-align:center;color:#9fb3cc;font-size:13px}
.status{
 background:#14243a;border-radius:12px;
 padding:14px;margin:15px 0;text-align:center
}
.cards{display:grid;grid-template-columns:1fr;gap:12px}
.card{
 background:#14243a;border:1px solid #29435f;
 border-radius:15px;padding:18px;text-align:center
}
.market{font-size:19px;font-weight:bold}
.signal{font-size:43px;font-weight:900;margin:15px 0}
.up{color:#16e69a}
.down{color:#ff536b}
.wait{color:#ffd166}
.info{font-size:13px;color:#bdcde0;line-height:1.8}
.small{font-size:12px;color:#9fb3cc;overflow-wrap:anywhere}
button{
 width:100%;padding:18px;border:0;border-radius:12px;
 background:#168cff;color:white;font-size:18px;
 font-weight:bold;margin:15px 0
}
#error{color:#ff687a}
</style>
</head>

<body>

<h2>QUOTEX 100 AI ULTRA</h2>
<div class="sub">QX QUANT • M1 SIGNAL DASHBOARD</div>

<div class="status">
 <div>FEED: <b id="connection">STARTING</b></div>
 <div class="info">
  Live ticks: <b id="ticks">0</b> |
  Candles: <b id="candles">0</b>
 </div>
 <div class="small" id="error"></div>
</div>

<button id="start" onclick="generate()">
 ⭐ START / GENERATE
</button>

<div class="cards" id="cards"></div>

<p class="small" style="text-align:center">
Signal-only. No automatic trading.
Confidence is not a guarantee of profit.
</p>

<script>
const names=["AUDCHF","AUDCHF OTC","USD/BDT OTC"];

function draw(data){
 document.getElementById("connection").textContent=data.connection||"UNKNOWN";
 document.getElementById("ticks").textContent=data.ticks||0;
 document.getElementById("candles").textContent=data.candles||0;
 document.getElementById("error").textContent=data.feed_error||"";

 const root=document.getElementById("cards");
 root.innerHTML="";

 names.forEach(name=>{
  const m=(data.markets||{})[name]||{};
  const signal=m.signal||"WAIT";

  const cls=signal==="UP"?"up":
            signal==="DOWN"?"down":"wait";

  const card=document.createElement("div");
  card.className="card";

  const title=document.createElement("div");
  title.className="market";
  title.textContent=name;

  const sig=document.createElement("div");
  sig.className="signal "+cls;
  sig.textContent=signal;

  const info=document.createElement("div");
  info.className="info";
  info.textContent=
   "Confidence: "+(m.confidence||0)+"%"+
   " | Completed candles: "+(m.candles||0);

  const reason=document.createElement("div");
  reason.className="small";
  reason.textContent=m.reason||m.note||"Waiting for data";

  card.append(title,sig,info,reason);
  root.appendChild(card);
 });
}

async function refresh(){
 try{
  const response=await fetch("/api/state");
  if(!response.ok) throw new Error("API "+response.status);
  draw(await response.json());
 }catch(error){
  document.getElementById("connection").textContent="API ERROR";
  document.getElementById("error").textContent=error.message;
 }
}

async function generate(){
 const button=document.getElementById("start");
 button.disabled=true;
 button.textContent="ANALYZING...";

 try{
  const response=await fetch("/api/generate");
  if(!response.ok) throw new Error("API "+response.status);
  const data=await response.json();
  draw({
   ...data,
   markets:data.results||{}
  });
 }catch(error){
  document.getElementById("error").textContent=error.message;
 }finally{
  button.disabled=false;
  button.textContent="⭐ START / GENERATE";
 }
}

refresh();
setInterval(refresh,3000);
</script>
</body>
</html>
"""


# ================= START =================

if __name__ == "__main__":
    os.makedirs("data", exist_ok=True)

    worker = threading.Thread(
        target=feed_worker,
        daemon=True,
        name="QX-Feed-Worker"
    )
    worker.start()

    log.info("QX QUANT DASHBOARD STARTED ON PORT %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        threaded=True
    )