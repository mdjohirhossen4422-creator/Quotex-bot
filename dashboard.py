#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
import logging

from collections import deque
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore, MultiFeed, TARGET_PAIRS
from scan import analyze_pair

logging.basicConfig(level=logging.INFO)

log = logging.getLogger("QXDashboard")

app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))

store = CandleStore()

feed = MultiFeed(
    assets=TARGET_PAIRS,
    periods=[60],
    wait_instruments=45,
    verbose=True
)

lock = threading.RLock()
scan_lock = threading.Lock()
scan_event = threading.Event()

state = {
    "running": True,
    "busy": False,
    "connection": "CONNECTING",
    "engine": "30 SCANNER + 70 CONFIRMATION",
    "timeframe": "M1",
    "auto_candle": True,
    "sensor_count": 100,
    "scanner_count": 30,
    "confirmation_count": 70,
    "last_scan": None,
    "message": "STARTING FEED",
    "pairs": {},
    "history": deque(maxlen=50)
}

for pair in TARGET_PAIRS:

    state["pairs"][pair] = {
        "signal": "WAIT",
        "confidence": 0,
        "candles": 0,
        "scanner_votes": 0,
        "confirmation_votes": 0,
        "rsi": 0,
        "reasons": ["Waiting for live candles"]
    }


def candle_status():

    result = {}

    for pair in TARGET_PAIRS:

        completed = store.get_candles(
            pair, 60, 300, completed_only=True
        )

        current = store.current_candle(pair, 60)

        result[pair] = {
            "completed": len(completed),
            "current": current,
            "count": len(completed) + (
                1 if current else 0
            )
        }

    return result


def perform_scan():

    if not scan_lock.acquire(blocking=False):
        return

    try:

        with lock:
            state["busy"] = True
            state["message"] = "SCANNING MARKET"

        results = {}

        for pair in TARGET_PAIRS:

            candles = store.get_candles(
                pair, 60, 300, completed_only=True
            )

            # Never request a signal without 8 closed candles.
            if len(candles) < 8:

                results[pair] = {
                    "signal": "WAIT",
                    "confidence": 0,
                    "candles": len(candles),
                    "scanner_votes": 0,
                    "confirmation_votes": 0,
                    "scanner_up": 0,
                    "scanner_down": 0,
                    "confirmation_up": 0,
                    "confirmation_down": 0,
                    "rsi": 0,
                    "reasons": [
                        "Need 8 completed candles; have "
                        + str(len(candles))
                    ]
                }

                continue

            analysis = analyze_pair(pair, store) or {}

            signal = str(
                analysis.get("signal", "WAIT")
            ).upper()

            if signal not in ("UP", "DOWN"):
                signal = "WAIT"

            results[pair] = {
                "signal": signal,
                "confidence": analysis.get("confidence", 0),
                "candles": analysis.get("candles", len(candles)),
                "scanner_votes": analysis.get("scanner_votes", 0),
                "confirmation_votes": analysis.get(
                    "confirmation_votes", 0
                ),
                "scanner_up": analysis.get("scanner_up", 0),
                "scanner_down": analysis.get("scanner_down", 0),
                "confirmation_up": analysis.get(
                    "confirmation_up", 0
                ),
                "confirmation_down": analysis.get(
                    "confirmation_down", 0
                ),
                "rsi": analysis.get("rsi", 0),
                "reasons": analysis.get("reasons", [])
            }

        with lock:

            state["pairs"].update(results)
            state["last_scan"] = int(time.time())

            state["history"].appendleft({
                "time": time.strftime("%H:%M:%S"),
                "results": {
                    pair: {
                        "signal": data["signal"],
                        "confidence": data["confidence"]
                    }
                    for pair, data in results.items()
                }
            })

            state["message"] = "SCAN COMPLETE"

    except Exception as exc:

        with lock:
            state["message"] = "SCAN ERROR: " + str(exc)

        log.exception("SCAN ERROR")

    finally:

        with lock:
            state["busy"] = False

        scan_lock.release()


def scan_worker():

    while True:

        scan_event.wait(timeout=5)
        scan_event.clear()

        perform_scan()


def connection_worker():

    while True:

        with lock:

            state["connection"] = (
                "CONNECTED" if feed.connected
                else "CONNECTING"
            )

        time.sleep(2)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():

    return jsonify({
        "ok": True,
        "service": "QX QUANT 100 AI ULTRA"
    })


@app.route("/api/state")
def api_state():

    with lock:

        result = dict(state)

        result["history"] = list(state["history"])

        result["pairs"] = dict(state["pairs"])

        result["candle_status"] = candle_status()

        result["connection"] = (
            "CONNECTED" if feed.connected
            else "CONNECTING"
        )

        result["database_candles"] = store.count()
        result["ticks"] = store.total_ticks()

        result["chart_data"] = {
            pair: store.get_candles(
                pair, 60, 24, completed_only=False
            )
            for pair in TARGET_PAIRS
        }

        result["feed_diagnostics"] = feed.status()

        return jsonify(result)


@app.route("/api/scan", methods=["POST"])
def api_scan():

    if scan_lock.locked():

        return jsonify({
            "ok": False,
            "message": "Scan already running"
        }), 409

    scan_event.set()

    return jsonify({
        "ok": True,
        "message": "Scan requested"
    })


HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT 100 AI ULTRA</title>

<style>
*{box-sizing:border-box}
body{
 margin:0;padding:12px;background:#07101e;
 color:#eaf2ff;font-family:Arial,sans-serif
}
.wrap{max-width:850px;margin:auto}
.head,.card{
 background:#101d30;border:1px solid #263b58;
 border-radius:17px;padding:16px;margin-bottom:13px
}
h1{font-size:22px;margin:0 0 8px}
.small,.muted{color:#9db2ce;font-size:12px}
.pill{
 display:inline-block;background:#183a35;color:#66edb5;
 border-radius:20px;padding:7px 10px;font-size:11px;margin:5px
}
.start{
 width:100%;border:0;border-radius:15px;padding:19px;
 background:linear-gradient(90deg,#087b57,#12b981);
 color:white;font-size:20px;font-weight:900;margin-bottom:13px
}
.start:disabled{opacity:.6}
.pair{font-size:17px;font-weight:bold}
.row{display:flex;justify-content:space-between;align-items:center;gap:8px}
.signal{
 text-align:center;font-size:48px;font-weight:900;
 padding:15px;border-radius:13px;margin:13px 0
}
.UP{background:#103d2c;color:#4af0a3}
.DOWN{background:#4b1925;color:#ff7589}
.WAIT{background:#423819;color:#ffdc73}
.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.metric{background:#091423;padding:11px 5px;border-radius:10px;text-align:center}
.metric small{display:block;color:#92a9c8;font-size:10px}
.metric b{display:block;font-size:17px;margin-top:6px}
.chart{
 height:110px;display:flex;align-items:stretch;gap:5px;
 padding:8px 0;border-bottom:1px solid #354861;overflow:hidden
}
.candle{height:90px;width:10px;min-width:10px;position:relative}
.wick{position:absolute;left:4px;width:2px}
.body{position:absolute;left:1px;width:8px;border-radius:2px}
.green{background:#25d99a}
.red{background:#ff667a}
.bar{height:7px;background:#263951;border-radius:8px;overflow:hidden}
.bar span{display:block;height:100%;background:#19c98e}
.timer{font-size:25px;color:#5be0ac;font-weight:bold}
.history{font-size:12px;color:#a9bdd8;line-height:1.8;overflow-wrap:anywhere}
@media(max-width:420px){
 body{padding:8px}
 .signal{font-size:42px}
 .metric b{font-size:15px}
}
</style>
</head>

<body>
<div class="wrap">

<div class="head">
<h1>⚡ QX QUANT 100 AI ULTRA</h1>
<div class="muted">30 SCANNER + 70 CONFIRMATION • OTC M1</div>
<span class="pill" id="connection">CONNECTING</span>
<span class="pill">AUTO CANDLE ON</span>
</div>

<button class="start" id="start" onclick="startScan()">
⭐ START / GENERATE
</button>

<div id="pairs"></div>

<div class="card">
<b>📊 AUTO CANDLE CONTROL</b>
<p class="small">Timeframe: M1 • Signal requires 8 completed candles</p>
<div class="row">
<span class="small">Next candle closes in</span>
<b class="timer" id="timer">--:--</b>
</div>
<p class="small" id="dbcount">Database candles: 0</p>
</div>

<div class="card">
<b>ENGINE STATUS</b>
<p class="small">30 scanner checks + 70 confirmation checks</p>
<div class="bar"><span style="width:100%"></span></div>
<p class="small" id="message">Starting...</p>
</div>

<div class="card">
<b>FEED DIAGNOSTICS</b>
<pre class="small" id="diagnostics" style="white-space:pre-wrap;overflow-wrap:anywhere">Waiting...</pre>
</div>

<div class="card">
<b>RECENT SIGNAL HISTORY</b>
<div id="history" class="history">No scan yet</div>
</div>

<div class="small" style="text-align:center;padding:12px">
SIGNAL ONLY • NO AUTOMATIC TRADING
<br>Confidence is a technical score, not a win probability.
</div>

</div>

<script>
const pairs = __PAIRS__;

function drawChart(data){

 if(!data || !data.length)
  return '<p class="small">Waiting for live candle ticks...</p>';

 const arr=data.slice(-24);
 const hi=Math.max(...arr.map(x=>Number(x[2])));
 const lo=Math.min(...arr.map(x=>Number(x[3])));
 const span=Math.max(hi-lo,1e-10);

 return '<div class="chart">'+arr.map(x=>{

  const o=Number(x[1]),h=Number(x[2]);
  const l=Number(x[3]),c=Number(x[4]);
  const cls=c>=o?'green':'red';

  return `
   <div class="candle">
    <div class="wick ${cls}"
     style="top:${(h-hi)/span*75+5}%;
     height:${Math.max(5,(h-l)/span*75)}%">
    </div>
    <div class="body ${cls}"
     style="top:${(h-Math.max(o,c))/span*75+5}%;
     height:${Math.max(5,Math.abs(c-o)/span*75)}%">
    </div>
   </div>`;
 }).join('')+'</div>';
}

function render(s){

 document.getElementById('connection').textContent=s.connection;
 document.getElementById('message').textContent=s.message;

 document.getElementById('dbcount').textContent=
  'Saved candles: '+s.database_candles+
  ' • Total ticks: '+s.ticks;

 let html='';

 for(const pair of pairs){

  const p=s.pairs[pair]||{};
  const cs=s.candle_status?.[pair]||{};
  const sig=p.signal||'WAIT';
  const n=cs.completed||0;

  html+=`
   <div class="card">
    <div class="row">
     <b class="pair">${pair}</b>
     <span class="pill">M1 OTC</span>
    </div>

    <div class="signal ${sig}">${sig}</div>

    <div class="metrics">
     <div class="metric">
      <small>CONFIDENCE</small>
      <b>${p.confidence||0}%</b>
     </div>
     <div class="metric">
      <small>COMPLETED CANDLES</small>
      <b>${n}/8</b>
     </div>
     <div class="metric">
      <small>RSI</small>
      <b>${p.rsi||'--'}</b>
     </div>
    </div>

    ${drawChart(s.chart_data?.[pair])}

    <p class="small">Scanner: ${p.scanner_votes||0}/30</p>
    <p class="small">Confirmation: ${p.confirmation_votes||0}/70</p>
    <p class="small">${(p.reasons||[]).join(' • ')}</p>
   </div>`;
 }

 document.getElementById('pairs').innerHTML=html;

 document.getElementById('history').innerHTML=
  (s.history||[]).slice(0,8).map(x=>
   x.time+' — '+Object.entries(x.results||{}).map(
    ([k,v])=>k+': '+v.signal
   ).join(' | ')
  ).join('<br>')||'No scan yet';

 const f=s.feed_diagnostics||{};
 const c=f.client||{};

 document.getElementById('diagnostics').textContent=
  'Transport: '+(c.transport_connected?'OPEN':'CLOSED')+
  '\nSocket.IO: '+(c.connected?'CONNECTED':'NOT CONNECTED')+
  '\nFeed ticks: '+(c.ticks_received||0)+
  '\nLast event: '+(c.last_event||'None')+
  '\nLast feed error: '+(c.last_error||'None')+
  '\nFeed error: '+(f.last_error||'None');
}

async function refresh(){

 try{

  const response=await fetch('/api/state');
  if(!response.ok) throw new Error('HTTP '+response.status);

  const data=await response.json();
  render(data);

  const remaining=60-(Math.floor(Date.now()/1000)%60);

  document.getElementById('timer').textContent=
   '00:'+String(remaining).padStart(2,'0');

 }catch(error){

  document.getElementById('message').textContent=
   'Dashboard connection error: '+error.message;
 }
}

async function startScan(){

 const button=document.getElementById('start');

 button.disabled=true;
 button.textContent='SCANNING...';

 try{

  const response=await fetch('/api/scan',{method:'POST'});
  const data=await response.json();

  if(!response.ok)
   throw new Error(data.message||'Scan failed');

 }catch(error){

  document.getElementById('message').textContent=error.message;

 }finally{

  setTimeout(()=>{
   button.disabled=false;
   button.textContent='⭐ START / GENERATE';
  },2000);
 }
}

refresh();
setInterval(refresh,2000);
</script>
</body>
</html>
""".replace("__PAIRS__", repr(list(TARGET_PAIRS)))


_services_started = False
_services_lock = threading.Lock()


def start_services():

    global _services_started

    with _services_lock:

        if _services_started:
            return

        _services_started = True

    feed.start(store)

    threading.Thread(
        target=scan_worker,
        daemon=True,
        name="scan-worker"
    ).start()

    threading.Thread(
        target=connection_worker,
        daemon=True,
        name="connection-worker"
    ).start()

    scan_event.set()


start_services()


if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )