#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import threading
from collections import deque
from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore, MultiFeed, TARGET_PAIRS
from scan import analyze_pair

app = Flask(__name__)

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

store = CandleStore()
feed = MultiFeed(
    assets=list(TARGET_PAIRS),
    periods=[60],
    wait_instruments=30,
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
    "message": "AUTO CANDLE STARTING",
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
        "reasons": []
    }


def candle_status():
    return {
        pair: {
            "count": len(store.get_candles(
                pair, 60, 300, completed_only=False
            )),
            "last": (
                store.get_candles(pair, 60, 1, False)[-1][0]
                if store.get_candles(pair, 60, 1, False)
                else None
            )
        }
        for pair in TARGET_PAIRS
    }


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

            try:
                result = analyze_pair(pair, store)
                if not isinstance(result, dict):
                    result = {}
            except Exception as exc:
                print("SCAN ERROR:", pair, repr(exc))
                result = {}

            signal = str(
                result.get("signal",
                result.get("direction", "WAIT"))
            ).upper()

            if signal not in ("UP", "DOWN"):
                signal = "WAIT"

            item = {
                "signal": signal,
                "confidence": round(float(
                    result.get("confidence", 0) or 0
                ), 1),
                "candles": len(candles),
                "scanner_votes": result.get("scanner_votes", 0),
                "confirmation_votes": result.get(
                    "confirmation_votes", 0
                ),
                "rsi": result.get("rsi", 0),
                "reasons": result.get("reasons", [])
            }

            results[pair] = item

        with lock:
            state["pairs"].update(results)
            state["last_scan"] = int(time.time())
            state["history"].appendleft({
                "time": time.strftime("%H:%M:%S"),
                "results": results.copy()
            })
            state["message"] = "SCAN COMPLETE"

    finally:
        with lock:
            state["busy"] = False
        scan_lock.release()


def scan_worker():
    while True:
        scan_event.wait(SCAN_INTERVAL)
        scan_event.clear()
        perform_scan()


def connection_worker():
    while True:
        try:
            state["connection"] = (
                "CONNECTED" if feed.connected else "CONNECTING"
            )
        except Exception:
            state["connection"] = "ERROR"
        time.sleep(2)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({"ok": True, "service": "QX QUANT"})


@app.route("/api/state")
def api_state():
    with lock:
        result = dict(state)
        result["history"] = list(state["history"])
        result["candle_status"] = candle_status()
        result["connection"] = (
            "CONNECTED" if feed.connected else "CONNECTING"
        )
        result["database_candles"] = store.count()
        return jsonify(result)


@app.route("/api/scan", methods=["POST"])
def api_scan():
    if scan_lock.locked():
        return jsonify({"ok": False, "message": "Scan busy"}), 409

    scan_event.set()
    return jsonify({"ok": True, "message": "Scan requested"})


HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QX QUANT 100 AI ULTRA</title>
<style>
*{box-sizing:border-box}
body{
 margin:0;background:#070d18;color:#eaf1ff;
 font-family:Arial,sans-serif;padding:14px
}
.wrap{max-width:900px;margin:auto}
.header{
 background:linear-gradient(120deg,#142a48,#102033);
 border:1px solid #263c5c;border-radius:18px;
 padding:20px;margin-bottom:15px
}
h1{font-size:23px;margin:0 0 8px}
.sub{color:#9db3d4;font-size:12px}
.status{
 display:inline-block;background:#123b2c;color:#54edab;
 padding:7px 12px;border-radius:20px;font-size:12px
}
.card{
 background:#101b2c;border:1px solid #243650;
 border-radius:17px;padding:16px;margin-bottom:14px
}
.row{display:flex;justify-content:space-between;align-items:center;gap:10px}
.pair{font-weight:bold;font-size:17px}
.signal{
 font-size:48px;font-weight:900;text-align:center;
 padding:18px 5px;border-radius:14px;margin:13px 0
}
.UP{background:#103d2c;color:#45f0a0}
.DOWN{background:#4b1925;color:#ff7385}
.WAIT{background:#423819;color:#ffdb6a}
.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.metric{background:#0a1423;border-radius:10px;padding:12px 8px;text-align:center}
.metric small{color:#93a8c4;display:block;font-size:11px}
.metric b{display:block;margin-top:6px;font-size:17px}
.start{
 width:100%;padding:19px;border:0;border-radius:15px;
 background:linear-gradient(90deg,#087b57,#10b981);
 color:white;font-size:20px;font-weight:900;margin-bottom:14px
}
.candle-head{font-size:16px;font-weight:bold;margin-bottom:12px}
.candle-info{color:#a9bdd8;font-size:13px;margin:8px 0}
.bar{height:8px;background:#26364d;border-radius:10px;overflow:hidden}
.bar span{display:block;height:100%;background:#20d99a;width:0%}
.timer{font-size:24px;font-weight:bold;color:#62dca9}
.chart{
 height:110px;display:flex;align-items:center;gap:5px;
 border-bottom:1px solid #33465e;padding:10px 0;overflow:hidden
}
.candle{width:9px;min-width:9px;position:relative;height:85px}
.wick{position:absolute;left:4px;width:2px;background:#8fa3bb}
.body{position:absolute;left:1px;width:8px;border-radius:2px}
.green{background:#25d99a}
.red{background:#ff667a}
.footer{text-align:center;color:#8397b5;font-size:11px;padding:15px}
button{cursor:pointer}
@media(max-width:480px){
 body{padding:9px}
 .metrics{grid-template-columns:repeat(3,1fr)}
 .signal{font-size:42px}
}
</style>
</head>
<body>
<div class="wrap">
 <div class="header">
  <h1>⚡ QX QUANT 100 AI ULTRA</h1>
  <div class="sub">30 SCANNER + 70 CONFIRMATION • OTC M1</div>
  <br>
  <span class="status" id="connection">CONNECTING</span>
  <span class="status">AUTO CANDLE ON</span>
 </div>

 <button class="start" id="start" onclick="startScan()">
  ⭐ START / GENERATE
 </button>

 <div id="pairs"></div>

 <div class="card">
  <div class="candle-head">📊 AUTO CANDLE CONTROL</div>
  <div class="row">
   <b>AUTO CANDLE</b>
   <span class="status" id="auto">ON</span>
  </div>
  <p class="candle-info">Timeframe: M1 • Period: 60 seconds</p>
  <p class="candle-info">Next candle timer</p>
  <div class="timer" id="timer">--:--</div>
  <p class="candle-info" id="dbcount">Database candles: 0</p>
 </div>

 <div class="card">
  <b>ENGINE STATUS</b>
  <p class="candle-info">30 Scanner Checks + 70 Confirmation Checks</p>
  <div class="bar"><span style="width:100%"></span></div>
  <p class="candle-info" id="message">Starting...</p>
 </div>

 <div class="card">
  <b>RECENT SIGNAL HISTORY</b>
  <div id="history" class="candle-info">No scan yet</div>
 </div>

 <div class="footer">
  SIGNAL ONLY • NO AUTOMATIC TRADING<br>
  Confidence is not a guarantee of future results.
 </div>
</div>

<script>
let lastState=null;

function candleChart(pair){
 let candles=lastState?.chart_data?.[pair]||[];
 if(!candles.length) return '<div class="candle-info">Waiting for live candles...</div>';
 return '<div class="chart">'+candles.map(c=>{
  let up=c[4]>=c[1];
  let cls=up?'green':'red';
  let high=Number(c[3]),low=Number(c[2]);
  let open=Number(c[1]),close=Number(c[4]);
  let range=Math.max(high-low,0.0000001);
  let top=20+(high-Math.max(open,close))/range*45;
  let bottom=20+(high-Math.min(open,close))/range*45;
  return `<div class="candle">
   <div class="wick ${cls}" style="top:${top}%;height:${Math.max(8,bottom-top)}%"></div>
   <div class="body ${cls}" style="top:${20+(high-Math.max(open,close))/range*45}%;height:${Math.max(7,Math.abs(close-open)/range*45)}%"></div>
  </div>`;
 }).join('')+'</div>';
}

function render(s){
 lastState=s;
 document.getElementById('connection').textContent=s.connection;
 document.getElementById('message').textContent=s.message;
 document.getElementById('dbcount').textContent='Database candles: '+s.database_candles;
 document.getElementById('auto').textContent=s.auto_candle?'ON':'OFF';

 let html='';
 for(let pair of ['USDBDT_otc','AUDCHF_otc']){
  let p=s.pairs[pair]||{};
  let sig=p.signal||'WAIT';
  let count=s.candle_status?.[pair]?.count||0;
  html+=`<div class="card">
   <div class="row">
    <span class="pair">${pair}</span>
    <span class="status">M1 LIVE</span>
   </div>
   <div class="signal ${sig}">${sig}</div>
   <div class="metrics">
    <div class="metric"><small>CONFIDENCE</small><b>${p.confidence||0}%</b></div>
    <div class="metric"><small>CANDLES</small><b>${count}</b></div>
    <div class="metric"><small>RSI</small><b>${p.rsi||'--'}</b></div>
   </div>
   ${candleChart(pair)}
   <div class="candle-info">Scanner votes: ${p.scanner_votes||0}</div>
   <div class="candle-info">Confirmation votes: ${p.confirmation_votes||0}</div>
  </div>`;
 }
 document.getElementById('pairs').innerHTML=html;

 let h=s.history||[];
 document.getElementById('history').innerHTML=h.slice(0,8).map(x=>
  `${x.time} — ${Object.entries(x.results||{}).map(([k,v])=>k+': '+v.signal).join(' | ')}`
 ).join('<br>')||'No scan yet';
}

async function refresh(){
 try{
  let r=await fetch('/api/state');
  let s=await r.json();
  render(s);
  let remaining=60-(Math.floor(Date.now()/1000)%60);
  document.getElementById('timer').textContent='00:'+String(remaining).padStart(2,'0');
 }catch(e){}
}
async function startScan(){
 let b=document.getElementById('start');
 b.disabled=true;b.textContent='SCANNING...';
 try{
  await fetch('/api/scan',{method:'POST'});
 }catch(e){}
 setTimeout(()=>{b.disabled=false;b.textContent='⭐ START / GENERATE'},3000);
}
refresh();
setInterval(refresh,2000);
</script>
</body>
</html>
"""


def start_services():
    feed.start(store)
    threading.Thread(target=scan_worker, daemon=True).start()
    threading.Thread(target=connection_worker, daemon=True).start()
    scan_event.set()


start_services()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, debug=False)