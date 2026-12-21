#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT — 3 PAIR M1 DASHBOARD
- AUDCHF live Forex feed through the existing CandleStore/MultiFeed.
- AUDCHF OTC and USD/BDT OTC are displayed but remain WAIT until a genuine
  feed for those exact symbols is connected. No synthetic prices/candles.
- Uses scan.py's analyze_pair() for the 8 completed M1 candle analysis.
- Records the next-candle outcome of each unique signal for basic forward testing.
- Signal-only. No auto trading. Confidence is a technical score, not a win rate.
"""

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
FRESH_SECONDS = 90
SCAN_INTERVAL = 5
HISTORY_LIMIT = 100

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("QX_DASHBOARD")

app = Flask(__name__)
store = CandleStore()
feed = None
lock = threading.RLock()

PAIRS = [
    {"id": "AUDCHF", "name": "AUD/CHF", "symbol": "AUDCHF", "otc": False},
    {"id": "AUDCHF_OTC", "name": "AUD/CHF OTC", "symbol": "AUDCHF_OTC", "otc": True},
    {"id": "USDBDT_OTC", "name": "USD/BDT OTC", "symbol": "USDBDT_OTC", "otc": True},
]

results = {
    p["id"]: {
        "name": p["name"], "signal": "WAIT", "confidence": 0,
        "candles": 0, "status": "WAIT", "message": "Press START to scan"
    } for p in PAIRS
}
history = deque(maxlen=HISTORY_LIMIT)
pending = {}  # pair_id -> {"signal": ..., "source_ts": ..., "close": ...}
stats = {"checked": 0, "wins": 0, "losses": 0, "draws": 0}


HTML = r"""
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT — 3 PAIR M1</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#07111f;color:#eef5ff;font-family:Arial,sans-serif}
header{background:#10243c;padding:18px 14px;text-align:center;border-bottom:1px solid #254766}
h1{font-size:23px;color:#39c9ff;margin:0 0 7px}
.sub{font-size:12px;color:#a9c0d9}
#connection{margin-top:10px;font-size:13px;color:#ffd166}
main{max-width:720px;margin:auto;padding:13px}
.panel,.paircard{background:#12243a;border:1px solid #29435f;border-radius:14px;padding:14px;margin-bottom:12px}
.timer{text-align:center;font-size:42px;font-weight:800;color:#40cfff;letter-spacing:2px;margin:8px}
.timerlabel{text-align:center;color:#9fb5ce;font-size:11px}
button{width:100%;padding:17px;border:0;border-radius:12px;background:#087df5;color:white;font-size:19px;font-weight:800}
button:disabled{opacity:.55}
.pairrow{display:flex;justify-content:space-between;align-items:center;gap:10px}
.pairname{font-weight:800;font-size:16px}
.signal{font-weight:900;font-size:23px;min-width:92px;text-align:center;padding:8px 10px;border-radius:9px;background:#20364e;color:#ffd166}
.signal.UP{color:#00e6a0}.signal.DOWN{color:#ff6177}.signal.WAIT{color:#ffd166}
.meta{font-size:12px;line-height:1.6;color:#a9bdd4;margin:9px 0 0}
.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:9px}
.stat{background:#091827;border-radius:9px;padding:11px}
.stat span{display:block;color:#9fb5ce;font-size:11px}
.stat b{display:block;font-size:20px;margin-top:5px}
.note{font-size:12px;line-height:1.6;color:#a9bdd4}
table{width:100%;border-collapse:collapse;font-size:12px}
td,th{padding:8px 5px;border-bottom:1px solid #29435f;text-align:left}
th{color:#9fb5ce}
.good{color:#00e6a0}.bad{color:#ff6177}
@media(max-width:420px){h1{font-size:20px}.signal{font-size:20px;min-width:82px}.timer{font-size:38px}}
</style>
</head>
<body>
<header>
<h1>QUOTEX 3 PAIR AI</h1>
<div class="sub">M1 • 8 COMPLETED CANDLES • SIGNAL ONLY</div>
<div id="connection">CONNECTING...</div>
<div class="timerlabel">NEXT M1 CANDLE IN</div>
<div id="timer" class="timer">01:00</div>
<div class="timerlabel">LIVE 60-SECOND COUNTDOWN</div>
</header>
<main>
<section class="panel">
<h3 style="margin:0 0 12px">THREE PAIR SIGNALS</h3>
<div id="pairs"></div>
<button id="start" onclick="startScan()">⭐ START / GENERATE</button>
<p class="note" id="message">Press START to scan all three pairs.</p>
</section>

<section class="panel">
<h3 style="margin:0 0 10px">LIVE FEED STATUS</h3>
<div class="grid">
 <div class="stat"><span>Received live ticks</span><b id="ticks">0</b></div>
 <div class="stat"><span>Saved candles</span><b id="candles">0</b></div>
 <div class="stat"><span>Last AUDCHF tick age</span><b id="age">—</b></div>
 <div class="stat"><span>Last scan</span><b id="lastscan">—</b></div>
</div>
</section>

<section class="panel">
<h3 style="margin:0 0 10px">FORWARD TEST — NEXT CANDLE</h3>
<div class="grid">
 <div class="stat"><span>Evaluated signals</span><b id="checked">0</b></div>
 <div class="stat"><span>Correct direction</span><b id="wins">0</b></div>
 <div class="stat"><span>Wrong direction</span><b id="losses">0</b></div>
 <div class="stat"><span>Observed hit rate</span><b id="rate">—</b></div>
</div>
<p class="note">This tracks signals against the next completed candle. It is a small live sample, not a guarantee or proof of future accuracy.</p>
<div id="history"></div>
</section>

<section class="panel note">
<b>IMPORTANT</b><br>
AUDCHF uses the connected public Forex feed, not Quotex OTC prices.<br>
AUDCHF OTC and USD/BDT OTC need a real feed for those exact symbols. Until then they stay WAIT; no fake signals or invented candles.<br><br>
No automatic trading. Confidence is a technical score, not a probability.
</section>
</main>
<script>
const pairNames=[["AUDCHF","AUD/CHF"],["AUDCHF_OTC","AUD/CHF OTC"],["USDBDT_OTC","USD/BDT OTC"]];
function timerTick(){
 const s=60-(Math.floor(Date.now()/1000)%60);
 document.getElementById("timer").textContent="00:"+String(s).padStart(2,"0");
}
function draw(d){
 const root=document.getElementById("pairs"); root.innerHTML="";
 pairNames.forEach(([id,name])=>{
  const x=(d.results||{})[id]||{};
  const card=document.createElement("div"); card.className="paircard";
  const row=document.createElement("div"); row.className="pairrow";
  const title=document.createElement("div"); title.className="pairname"; title.textContent=name;
  const badge=document.createElement("div"); badge.className="signal "+(x.signal||"WAIT"); badge.textContent=x.signal||"WAIT";
  row.append(title,badge); card.append(row);
  const info=document.createElement("p"); info.className="meta";
  info.textContent=(x.message||"Waiting")+" | Candles: "+(x.candles||0)+"/8 | Score: "+(x.confidence||0)+"%";
  card.append(info); root.append(card);
 });
 document.getElementById("connection").textContent=d.connection||"UNKNOWN";
 document.getElementById("ticks").textContent=d.ticks||0;
 document.getElementById("candles").textContent=d.candles||0;
 document.getElementById("age").textContent=d.audchf_tick_age==null?"—":d.audchf_tick_age+"s";
 document.getElementById("lastscan").textContent=d.last_scan?new Date(d.last_scan*1000).toLocaleTimeString():"—";
 const s=d.forward_stats||{};
 document.getElementById("checked").textContent=s.checked||0;
 document.getElementById("wins").textContent=s.wins||0;
 document.getElementById("losses").textContent=s.losses||0;
 const n=(s.wins||0)+(s.losses||0);
 document.getElementById("rate").textContent=n?((100*s.wins/n).toFixed(1)+"%"):"—";
 const hist=document.getElementById("history");
 const rows=d.history||[];
 hist.innerHTML=rows.length?'<table><tr><th>Pair</th><th>Signal</th><th>Outcome</th></tr>'+rows.slice(-8).reverse().map(x=>'<tr><td>'+x.name+'</td><td>'+x.signal+'</td><td class="'+(x.outcome==="WIN"?"good":x.outcome==="LOSS"?"bad":"")+'">'+x.outcome+'</td></tr>').join("")+'</table>':'<p class="note">No completed forward-test results yet.</p>';
}
async function refresh(){
 try{const r=await fetch("/api/state",{cache:"no-store"});draw(await r.json());}
 catch(e){document.getElementById("connection").textContent="DASHBOARD API ERROR";}
}
async function startScan(){
 const b=document.getElementById("start");b.disabled=true;b.textContent="SCANNING...";
 try{
  const a=await fetch("/api/start",{method:"POST"});const ad=await a.json();
  document.getElementById("message").textContent=ad.message||"Feed check requested";
  await fetch("/api/scan",{method:"POST"});await refresh();
 }catch(e){document.getElementById("message").textContent="Scan failed: "+e.message;}
 finally{b.disabled=false;b.textContent="⭐ START / GENERATE";}
}
timerTick();refresh();setInterval(timerTick,1000);setInterval(refresh,2500);
</script>
</body>
</html>
"""


def normalize(value):
    return "".join(c for c in str(value).upper() if c.isalnum())


def get_fresh_tick(symbol, feed_status):
    tick_map = feed_status.get("last_tick", {}) or {}
    now = time.time()
    for name, stamp in tick_map.items():
        if normalize(name) == normalize(symbol):
            try:
                stamp = float(stamp)
                if stamp > 100000000000:
                    stamp /= 1000.0
                age = max(0, int(now - stamp))
                return age if age <= FRESH_SECONDS else None
            except (TypeError, ValueError):
                return None
    return None


def find_actual_symbol(symbol):
    available = store.assets()
    return next((x for x in available if normalize(x) == normalize(symbol)), None)


def evaluate_previous_signal(pair_id, pair_name, candles):
    """Evaluate a saved prediction once the next completed candle is available."""
    if len(candles) < 2:
        return
    previous = pending.get(pair_id)
    if not previous:
        return
    latest = candles[-1]
    latest_ts = int(latest[0])
    if latest_ts <= previous["source_ts"]:
        return

    op, cl = float(latest[1]), float(latest[4])
    actual = "UP" if cl > op else "DOWN" if cl < op else "DRAW"
    predicted = previous["signal"]
    outcome = "DRAW" if actual == "DRAW" else ("WIN" if actual == predicted else "LOSS")

    with lock:
        stats["checked"] += 1
        if outcome == "WIN":
            stats["wins"] += 1
        elif outcome == "LOSS":
            stats["losses"] += 1
        else:
            stats["draws"] += 1
        history.append({
            "pair": pair_id, "name": pair_name, "signal": predicted,
            "actual": actual, "outcome": outcome,
            "source_ts": previous["source_ts"], "result_ts": latest_ts
        })
        pending.pop(pair_id, None)


def scan_one(pair, feed_status):
    name, symbol = pair["name"], pair["symbol"]

    # The configured MultiFeed is Forex-only. Never pretend it supplies OTC.
    if pair["otc"]:
        return {
            "name": name, "signal": "WAIT", "confidence": 0,
            "candles": 0, "ticks": 0, "status": "WAIT",
            "message": "REAL OTC FEED NOT CONNECTED"
        }

    actual = find_actual_symbol(symbol)
    if not actual:
        return {
            "name": name, "signal": "WAIT", "confidence": 0,
            "candles": 0, "ticks": feed_status.get("ticks_received", 0),
            "status": "WAIT", "message": "AUDCHF not found in live feed"
        }

    age = get_fresh_tick(actual, feed_status)
    if age is None:
        return {
            "name": name, "signal": "WAIT", "confidence": 0,
            "candles": 0, "ticks": feed_status.get("ticks_received", 0),
            "status": "WAIT", "message": "No fresh AUDCHF live tick"
        }

    candles = store.get_candles(actual, PERIOD, 120, True)
    count = len(candles)
    evaluate_previous_signal(pair["id"], name, candles)

    if count < MIN_CANDLES:
        return {
            "name": name, "signal": "WAIT", "confidence": 0,
            "candles": count, "ticks": feed_status.get("ticks_received", 0),
            "status": "WAIT", "message": "Collecting completed M1 candles"
        }

    analysis = analyze_pair(actual, store, period=PERIOD)
    signal = str(analysis.get("signal", "WAIT")).upper()
    if signal not in ("UP", "DOWN"):
        signal = "WAIT"

    confidence = float(analysis.get("confidence", 0) or 0)
    status = analysis.get("status", "WAIT")
    message = analysis.get("note", "Analysis complete")

    # Save one prediction per completed-candle timestamp; do not overwrite
    # a prediction repeatedly during the same M1 candle.
    source_ts = int(candles[-1][0])
    if signal in ("UP", "DOWN"):
        old = pending.get(pair["id"])
        if not old or old.get("source_ts") != source_ts:
            pending[pair["id"]] = {
                "signal": signal, "source_ts": source_ts,
                "source_close": float(candles[-1][4])
            }

    return {
        "name": name, "signal": signal,
        "confidence": round(confidence, 1),
        "candles": count, "ticks": feed_status.get("ticks_received", 0),
        "status": status, "message": message,
        "tick_age": age, "rsi": analysis.get("rsi")
    }


last_scan = 0


def run_all():
    global results, last_scan
    fs = feed.status() if feed else {}
    updated = {}
    for pair in PAIRS:
        try:
            updated[pair["id"]] = scan_one(pair, fs)
        except Exception as exc:
            log.exception("Scan failed for %s", pair["name"])
            updated[pair["id"]] = {
                "name": pair["name"], "signal": "WAIT",
                "confidence": 0, "candles": 0, "ticks": 0,
                "status": "ERROR", "message": str(exc)[:140]
            }
    with lock:
        results = updated
        last_scan = int(time.time())
    return updated


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify(status="ok", app="QX QUANT 3 PAIR")


@app.route("/api/state")
def api_state():
    fs = feed.status() if feed else {}
    age = get_fresh_tick("AUDCHF", fs)
    with lock:
        current_results = dict(results)
        current_history = list(history)
        current_stats = dict(stats)
        scan_time = last_scan
    return jsonify({
        "connection": "CONNECTED" if fs.get("connected") else "WAITING FOR FEED",
        "provider": fs.get("provider", "Not connected"),
        "market_type": fs.get("market_type", "Unknown"),
        "ticks": fs.get("ticks_received", 0),
        "candles": store.count(),
        "audchf_tick_age": age,
        "last_scan": scan_time,
        "results": current_results,
        "history": current_history,
        "forward_stats": current_stats,
        "feed_error": fs.get("last_error")
    })


@app.route("/api/start", methods=["POST"])
def api_start():
    if not feed:
        return jsonify(ok=False, message="Feed is still starting"), 503
    try:
        feed.start(store)
        return jsonify(ok=True, message="Feed checked; scanning available real data")
    except Exception as exc:
        log.exception("Feed start failed")
        return jsonify(ok=False, message=str(exc)[:180]), 503


@app.route("/api/scan", methods=["POST"])
def api_scan():
    data = run_all()
    return jsonify(ok=True, results=data)


def feed_worker():
    global feed
    while True:
        try:
            feed = MultiFeed(assets=["AUDCHF"], periods=[PERIOD])
            feed.start(store)
            log.info("AUDCHF Forex feed worker started")
            while True:
                time.sleep(5)
                status = feed.status()
                if status.get("last_error"):
                    log.warning("Feed status: %s", status["last_error"])
        except Exception:
            log.exception("Feed worker crashed")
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
            log.exception("Scanner worker crashed")
        time.sleep(SCAN_INTERVAL)


def main():
    threading.Thread(target=feed_worker, daemon=True, name="feed-worker").start()
    threading.Thread(target=scanner_worker, daemon=True, name="scanner-worker").start()
    log.info("QX QUANT 3 PAIR dashboard starting on port %s", PORT)
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False, threaded=True)


if __name__ == "__main__":
    main()