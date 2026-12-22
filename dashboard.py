#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging
import traceback

from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore, MultiFeed


# ================= CONFIG =================

PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 2
FEED_RETRY = 10

MARKETS = {
    "AUDCHF": ["AUDCHF", "AUDCHF_otc", "AUDCHF-OTC"],
    "AUDCHF OTC": ["AUDCHF_otc", "AUDCHF-OTC", "AUDCHF OTC"],
    "USD/BDT OTC": ["USDBDT_otc", "USD/BDT_otc", "USDBDT-OTC"],
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("QX-DASHBOARD")

app = Flask(__name__)

store = CandleStore(
    os.environ.get("CANDLE_DB", "data/candles.db")
)

lock = threading.RLock()

state = {
    "connection": "STARTING",
    "feed_error": None,
    "markets": {},
    "available": [],
    "candles": 0,
    "ticks": 0,
    "last_update": None,
    "engine": "QX QUANT LIVE M1",
    "timeframe": "M1",
}

current_feed = None
running = True


# ================= HELPERS =================

def safe_call(obj, method, default=None, *args):
    try:
        fn = getattr(obj, method, None)
        if callable(fn):
            return fn(*args)
    except Exception:
        log.exception("Method failed: %s", method)
    return default


def normalize_symbol(value):
    return str(value).strip().upper().replace("/", "").replace("-", "_")


def match_market(available, aliases):
    wanted = {normalize_symbol(x) for x in aliases}

    for item in available:
        symbol = item

        if isinstance(item, dict):
            symbol = (
                item.get("symbol")
                or item.get("name")
                or item.get("asset")
                or ""
            )

        normalized = normalize_symbol(symbol)

        if normalized in wanted:
            return str(symbol)

    return None


def get_feed_assets(feed):
    if feed is None:
        return []

    # IMPORTANT: assets are obtained from MultiFeed, not CandleStore.
    result = safe_call(feed, "get_assets", [])

    if result is None:
        return []

    if isinstance(result, dict):
        return list(result.keys())

    if isinstance(result, (list, tuple, set)):
        return list(result)

    return []


def get_store_stats():
    result = safe_call(store, "get_stats", {})
    return result if isinstance(result, dict) else {}


def get_candle_count(stats):
    for key in ("candles", "candle_count", "closed_candles"):
        try:
            if key in stats:
                return int(stats[key] or 0)
        except (TypeError, ValueError):
            pass
    return 0


def get_tick_count(stats):
    for key in ("ticks", "tick_count", "total_ticks"):
        try:
            if key in stats:
                return int(stats[key] or 0)
        except (TypeError, ValueError):
            pass
    return 0


# ================= SIGNAL ANALYSIS =================

def read_candles(symbol):
    result = safe_call(
        store,
        "get_candles",
        [],
        symbol,
        limit=8
    )

    return result if isinstance(result, (list, tuple)) else []


def candle_values(candle):
    """
    Supports common candle dictionary and tuple formats.
    Expected tuple format from the earlier candle builder:
    timestamp, open, close, high, low
    """

    try:
        if isinstance(candle, dict):
            o = candle.get("open", candle.get("o"))
            c = candle.get("close", candle.get("c"))
            h = candle.get("high", candle.get("h"))
            l = candle.get("low", candle.get("l"))

        elif isinstance(candle, (list, tuple)) and len(candle) >= 5:
            o = candle[1]
            c = candle[2]
            h = candle[3]
            l = candle[4]

        else:
            return None

        return float(o), float(c), float(h), float(l)

    except (TypeError, ValueError):
        return None


def analyze_market(symbol):
    candles = read_candles(symbol)

    if len(candles) < 8:
        return {
            "signal": "WAIT",
            "confidence": 0,
            "reason": f"Need 8 candles; received {len(candles)}",
            "candles": len(candles),
        }

    values = [candle_values(x) for x in candles[-8:]]

    if any(x is None for x in values):
        return {
            "signal": "WAIT",
            "confidence": 0,
            "reason": "Candle format not recognized",
            "candles": len(candles),
        }

    up = sum(1 for o, c, h, l in values if c > o)
    down = sum(1 for o, c, h, l in values if c < o)

    if up >= 6:
        signal = "UP"
        confidence = min(85, 50 + up * 4)
    elif down >= 6:
        signal = "DOWN"
        confidence = min(85, 50 + down * 4)
    else:
        signal = "WAIT"
        confidence = 0

    return {
        "signal": signal,
        "confidence": confidence,
        "reason": f"8-candle direction: UP {up}/8, DOWN {down}/8",
        "candles": len(candles),
    }


# ================= FEED WORKER =================

def feed_worker():
    global current_feed

    while running:
        feed = None

        try:
            log.info("Starting MarketQX feed...")

            feed = MultiFeed(
                assets=None,
                periods=[PERIOD],
                wait_instruments=75,
                verbose=True
            )

            current_feed = feed

            feed.connect()

            log.info("Feed connect method returned")

            # Correct: get_assets belongs to MultiFeed.
            available = get_feed_assets(feed)

            log.info("Feed instruments received: %s", len(available))

            with lock:
                state["available"] = [str(x) for x in available]
                state["connection"] = (
                    "CONNECTED" if available else "NO INSTRUMENTS"
                )
                state["feed_error"] = None

            if not available:
                raise RuntimeError(
                    "MultiFeed returned no instruments"
                )

            for label, aliases in MARKETS.items():
                matched = match_market(available, aliases)

                with lock:
                    state["markets"][label] = {
                        "symbol": matched,
                        "signal": "WAIT",
                        "confidence": 0,
                        "reason": (
                            "Instrument found; waiting for candles"
                            if matched else
                            "Exact instrument not found in feed"
                        ),
                        "candles": 0,
                    }

                log.info("%s matched symbol: %s", label, matched)

            while running:
                # Refresh instrument list from MultiFeed.
                available = get_feed_assets(feed)

                stats = get_store_stats()

                with lock:
                    state["available"] = [str(x) for x in available]
                    state["candles"] = get_candle_count(stats)
                    state["ticks"] = get_tick_count(stats)
                    state["last_update"] = int(time.time())

                    if available:
                        state["connection"] = "CONNECTED"

                    for label, aliases in MARKETS.items():
                        matched = match_market(available, aliases)
                        market = state["markets"].setdefault(label, {})

                        market["symbol"] = matched

                        if matched:
                            analysis = analyze_market(matched)
                            market.update(analysis)
                        else:
                            market.update({
                                "signal": "WAIT",
                                "confidence": 0,
                                "reason": "Instrument not found",
                                "candles": 0,
                            })

                time.sleep(SCAN_INTERVAL)

        except Exception as exc:
            error_text = (
                f"{type(exc).__name__}: {exc}"
            )

            log.error("FEED LOOP FULL ERROR: %s", error_text)
            log.error(traceback.format_exc())

            with lock:
                state["connection"] = "ERROR"
                state["feed_error"] = error_text

            time.sleep(FEED_RETRY)

        finally:
            if feed is not None:
                safe_call(feed, "close", None)

            if current_feed is feed:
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
    with lock:
        return jsonify({
            **state,
            "markets": {
                k: dict(v) for k, v in state["markets"].items()
            }
        })


@app.route("/api/generate")
def api_generate():
    with lock:
        results = {}

        for label, market in state["markets"].items():
            symbol = market.get("symbol")

            if not symbol:
                results[label] = {
                    "signal": "WAIT",
                    "reason": "Market unavailable",
                }
                continue

            results[label] = analyze_market(symbol)

        return jsonify({
            "results": results,
            "time": int(time.time()),
        })


# ================= DASHBOARD UI =================

HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT LIVE</title>

<style>
*{box-sizing:border-box}
body{
  margin:0;background:#08111f;color:#fff;
  font-family:Arial,sans-serif;padding:15px
}
h2{text-align:center;color:#35d6ff}
.sub{text-align:center;color:#aab8cc;font-size:13px}
.status{
  background:#14243a;border-radius:12px;
  padding:13px;margin:15px 0;text-align:center
}
.cards{display:grid;grid-template-columns:1fr;gap:12px}
.card{
  background:#14243a;border:1px solid #263d59;
  border-radius:15px;padding:17px;text-align:center
}
.market{font-size:18px;font-weight:bold}
.signal{
  font-size:40px;font-weight:900;
  margin:15px 0;color:#aab8cc
}
.up{color:#16e69a}
.down{color:#ff536b}
.wait{color:#ffd166}
.info{font-size:13px;color:#b7c7d9;line-height:1.8}
button{
  width:100%;padding:17px;border:0;border-radius:12px;
  background:#168cff;color:#fff;font-size:18px;
  font-weight:bold;margin:15px 0
}
.small{font-size:12px;color:#9fb1c7;text-align:center}
#error{color:#ff687a;overflow-wrap:anywhere}
</style>
</head>

<body>
<h2>QUOTEX 100 AI ULTRA</h2>
<div class="sub">QX QUANT • LIVE OTC • M1</div>

<div class="status">
  <div>FEED: <b id="connection">CONNECTING</b></div>
  <div class="info">
    Live ticks: <b id="ticks">0</b> |
    Candles: <b id="candles">0</b>
  </div>
  <div class="small" id="error"></div>
</div>

<button onclick="generate()">⭐ START / GENERATE SIGNALS</button>

<div class="cards" id="cards"></div>

<p class="small">
Signals are technical estimates, not guarantees.
Signal-only dashboard. No automatic trading.
</p>

<script>
const names=["AUDCHF","AUDCHF OTC","USD/BDT OTC"];

function draw(data){
  document.getElementById("connection").textContent=data.connection;
  document.getElementById("ticks").textContent=data.ticks;
  document.getElementById("candles").textContent=data.candles;
  document.getElementById("error").textContent=data.feed_error || "";

  const root=document.getElementById("cards");
  root.innerHTML="";

  names.forEach(name=>{
    const m=(data.markets||{})[name]||{};
    const signal=m.signal||"WAIT";
    const cls=signal==="UP"?"up":signal==="DOWN"?"down":"wait";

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
      " | Candles: "+(m.candles||0);

    const reason=document.createElement("div");
    reason.className="small";
    reason.textContent=m.reason||"Waiting for feed";

    card.append(title,sig,info,reason);
    root.appendChild(card);
  });
}

async function refresh(){
  try{
    const r=await fetch("/api/state");
    const data=await r.json();
    draw(data);
  }catch(e){
    document.getElementById("connection").textContent="API ERROR";
  }
}

async function generate(){
  const button=document.querySelector("button");
  button.textContent="ANALYZING...";
  try{
    await fetch("/api/generate");
    await refresh();
  }catch(e){
    console.error(e);
  }
  button.textContent="⭐ START / GENERATE SIGNALS";
}

refresh();
setInterval(refresh,2000);
</script>
</body>
</html>
"""


# ================= START =================

if __name__ == "__main__":
    os.makedirs("data", exist_ok=True)

    worker = threading.Thread(
        target=feed_worker,
        daemon=True
    )
    worker.start()

    log.info("QX QUANT DASHBOARD STARTED on port %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        threaded=True
    )