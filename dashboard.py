#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUOTEX AI ULTRA - real-feed-only M1 dashboard."""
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
MIN_CONFIDENCE = float(os.getenv("MIN_CONFIDENCE", "58"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("QUOTEX_ULTRA")
app = Flask(__name__)
store = CandleStore()
lock = threading.RLock()
feed = None
started_at = int(time.time())

state = {
    "connection": "STARTING", "auto_analysis": True, "busy": False,
    "engine": "QX ULTRA 8 CANDLE 30+70", "sensor_count": 100,
    "timeframe": "M1", "pair_count": 0, "candles": 0, "ticks": 0,
    "ready": 0, "scanned": 0, "completed_candles": 0,
    "signal": "WAIT", "latest": [], "history": deque(maxlen=30),
    "message": "Waiting for real market feed", "last_update": None,
    "feed_error": None, "feed_connected": False
}

HTML = r"""
<!doctype html><html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QUOTEX AI ULTRA</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#080e1b;color:#fff;font-family:Arial,sans-serif}
header{text-align:center;padding:20px 10px;background:#101c31;border-bottom:1px solid #263c5d}
h1{margin:0;color:#32c8ff;font-size:26px}.subtitle{color:#8fa9ca;font-size:12px;margin-top:8px}
.container{max-width:850px;margin:auto;padding:14px}.card{background:#111e33;border:1px solid #253b5c;border-radius:15px;padding:16px;margin-bottom:14px}
.signal{background:#192a40;border-radius:13px;text-align:center;padding:25px 10px;font-size:52px;font-weight:bold;color:#ffc857}
.UP{color:#00e5a0!important}.DOWN{color:#ff536b!important}.WAIT{color:#ffc857!important}
.status{display:inline-block;padding:7px 13px;border-radius:20px;background:#143d35;color:#00e5a0;font-size:12px}
button{width:100%;padding:17px;border:0;border-radius:12px;color:white;font-size:18px;font-weight:bold;background:#087ef5;margin-top:14px}
button:disabled{opacity:.5}.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.stat{background:#0b172a;padding:14px;border-radius:11px}.stat small{color:#8da6c5;font-size:12px}
.stat strong{display:block;font-size:20px;margin-top:8px;overflow-wrap:anywhere}
.progress{height:12px;background:#263750;border-radius:20px;overflow:hidden;margin-top:12px}
.bar{height:100%;width:0;background:#08c995;transition:.3s}table{width:100%;border-collapse:collapse;font-size:13px}
th,td{padding:11px 5px;text-align:left;border-bottom:1px solid #293b54}th{color:#8da6c5}
.note{font-size:12px;color:#95abc8;line-height:1.7}.section-title{font-size:16px;margin:0 0 15px}
footer{text-align:center;color:#8399b6;font-size:11px;padding:15px}
@media(max-width:380px){h1{font-size:22px}.signal{font-size:43px}}
</style></head><body>
<header><h1>QUOTEX AI ULTRA</h1><div class="subtitle">100 SENSOR HYBRID • OTC MARKET • M1</div><br>
<span class="status" id="connection-pill">STARTING</span></header>
<div class="container">
<div class="card"><div style="text-align:center;color:#8fa9ca">LATEST SIGNAL</div>
<div id="signal" class="signal WAIT">WAIT</div><div id="pair" style="text-align:center;margin-top:13px">Waiting for market data</div>
<button id="start" onclick="startScan()">⭐ START / GENERATE</button></div>
<div class="card"><h3 class="section-title">MARKET STATUS</h3><div class="grid">
<div class="stat"><small>Connection</small><strong id="conn">STARTING</strong></div>
<div class="stat"><small>M1 Candle Timer</small><strong id="timer">--:--</strong></div>
<div class="stat"><small>Market Pairs</small><strong id="pairs">0</strong></div>
<div class="stat"><small>Saved Candles</small><strong id="candles">0</strong></div>
<div class="stat"><small>Received Ticks</small><strong id="ticks">0</strong></div>
<div class="stat"><small>Ready Pairs</small><strong id="ready">0</strong></div>
</div></div>
<div class="card"><h3 class="section-title">AUTO 8 CANDLE ANALYSIS</h3>
<div class="grid"><div class="stat"><small>Best Pair Candle Count</small><strong id="candle-count">0 / 8</strong></div>
<div class="stat"><small>AI Sensors</small><strong>100 (weighted rules)</strong></div></div>
<div class="progress"><div class="bar" id="bar"></div></div><p class="note" id="message">Waiting for completed candles...</p></div>
<div class="card"><h3 class="section-title">AI SIGNAL DETAILS</h3><div class="grid">
<div class="stat"><small>Confidence score</small><strong id="confidence">--</strong></div>
<div class="stat"><small>Agreement score</small><strong id="agreement">--</strong></div>
<div class="stat"><small>Scanned Pairs</small><strong id="scanned">0</strong></div>
<div class="stat"><small>Preferred Pair</small><strong>AUD/CHF OTC</strong></div>
</div></div>
<div class="card"><h3 class="section-title">LIVE OTC SIGNALS</h3><table><thead><tr><th>PAIR</th><th>SIGNAL</th><th>SCORE</th></tr></thead>
<tbody id="signals"><tr><td colspan="3">Waiting for real market data</td></tr></tbody></table></div>
<div class="card"><h3 class="section-title">RECENT HISTORY</h3><div id="history" class="note">No signal history</div></div>
<div class="card"><p class="note">SIGNAL ONLY • NO AUTOMATIC TRADING. Confidence is a technical score, not a probability or guarantee. Only genuine received market ticks are used. A signal can be wrong.</p></div>
</div><footer>QUOTEX AI ULTRA • M1 OTC</footer>
<script>
let serverOffset=0;
function fmt(n){return Number(n||0).toLocaleString()}
async function refresh(){
 try{
  const r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);
  const d=await r.json();
  document.getElementById('conn').textContent=d.connection;
  document.getElementById('connection-pill').textContent=d.connection;
  document.getElementById('pairs').textContent=fmt(d.pair_count);
  document.getElementById('candles').textContent=fmt(d.candles);
  document.getElementById('ticks').textContent=fmt(d.ticks);
  document.getElementById('ready').textContent=fmt(d.ready);
  document.getElementById('scanned').textContent=fmt(d.scanned);
  document.getElementById('candle-count').textContent=d.completed_candles+' / 8';
  document.getElementById('bar').style.width=Math.min(100,d.completed_candles/8*100)+'%';
  document.getElementById('message').textContent=d.message+(d.feed_error?' | Feed: '+d.feed_error:'');
  const s=document.getElementById('signal');s.textContent=d.signal||'WAIT';s.className='signal '+(d.signal||'WAIT');
  const best=(d.latest||[])[0];document.getElementById('pair').textContent=best?best.pair:'No qualifying signal';
  document.getElementById('confidence').textContent=best?best.confidence+'%':'--';
  document.getElementById('agreement').textContent=best&&best.agreement!=null?best.agreement+'%':'--';
  document.getElementById('signals').innerHTML=(d.latest||[]).map(x=>'<tr><td>'+safe(x.pair)+'</td><td class="'+safe(x.signal)+'">'+safe(x.signal)+'</td><td>'+x.confidence+'%</td></tr>').join('')||'<tr><td colspan="3">WAITING — no qualifying signal</td></tr>';
  document.getElementById('history').textContent=(d.history||[]).join(' | ')||'No signal history';
  if(d.server_time)serverOffset=d.server_time*1000-Date.now();
  const sec=d.server_time||Math.floor(Date.now()/1000);
  document.getElementById('timer').textContent=String(59-(sec%60)).padStart(2,'0')+'s';
 }catch(e){document.getElementById('message').textContent='Dashboard API error: '+e.message;}
}
function safe(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
async function startScan(){
 const b=document.getElementById('start');b.disabled=true;b.textContent='ANALYZING...';
 try{const r=await fetch('/api/scan',{method:'POST'});const d=await r.json();document.getElementById('message').textContent=d.message;await refresh();}
 catch(e){document.getElementById('message').textContent='Scan request failed: '+e.message;}
 finally{b.disabled=false;b.textContent='⭐ START / GENERATE';}
}
refresh();setInterval(refresh,2500);
</script></body></html>
"""

def get_assets():
    try:
        return store.assets()
    except Exception:
        log.exception("Cannot read configured pair list")
        return []

def get_count(method):
    try:
        return int(getattr(store, method)())
    except Exception:
        log.exception("Counter failed: %s", method)
        return 0

def run_scan():
    with lock:
        if state["busy"]:
            return False, "Analysis is already running"
        state["busy"] = True
    try:
        assets = get_assets()
        results, ready, best_count = [], 0, 0
        for pair in sorted(assets, key=lambda p: (0 if "AUDCHF" in p.upper() else 1, p)):
            candles = store.get_candles(pair, period=PERIOD, limit=120, completed_only=True)
            best_count = max(best_count, len(candles))
            if len(candles) < MIN_CANDLES:
                continue
            ready += 1
            item = analyze_pair(pair, store, period=PERIOD)
            if not isinstance(item, dict):
                continue
            signal = str(item.get("signal", "WAIT")).upper()
            confidence = float(item.get("confidence", 0) or 0)
            if signal in ("UP", "DOWN") and confidence >= MIN_CONFIDENCE:
                agreement = item.get("agreement")
                results.append({
                    "pair": pair, "signal": signal,
                    "confidence": round(confidence, 1),
                    "agreement": round(float(agreement), 1) if agreement is not None else None,
                    "status": item.get("status", "PREVIEW"),
                    "note": item.get("note", "")
                })
        results.sort(key=lambda x: (0 if "AUDCHF" in x["pair"].upper() else 1, -x["confidence"]))
        with lock:
            state["ready"] = ready
            state["scanned"] = len(assets)
            state["completed_candles"] = min(8, best_count)
            state["latest"] = results
            state["last_update"] = int(time.time())
            if results:
                top = results[0]
                state["signal"] = top["signal"]
                state["history"].appendleft(f'{top["pair"]} {top["signal"]} {top["confidence"]}%')
                state["message"] = "Analysis complete using stored completed candles"
            else:
                state["signal"] = "WAIT"
                state["message"] = "Collecting 8 completed M1 candles" if ready == 0 else "No signal passed the configured technical filters"
        return True, state["message"]
    except Exception as exc:
        log.exception("Scan failed")
        with lock:
            state["signal"] = "WAIT"
            state["message"] = "Scan error: " + str(exc)[:180]
        return False, state["message"]
    finally:
        with lock:
            state["busy"] = False

@app.route("/")
def home():
    return render_template_string(HTML)

@app.route("/health")
def health():
    return jsonify({"status": "ok", "time": int(time.time())})

@app.route("/api/state")
def api_state():
    assets = get_assets()
    feed_status = feed.status() if feed else {}
    client = feed_status.get("client", {}) if isinstance(feed_status, dict) else {}
    connected = bool(feed_status.get("connected"))
    with lock:
        state["connection"] = "CONNECTED" if connected else ("ERROR" if feed_status.get("last_error") else "CONNECTING")
        state["feed_connected"] = connected
        state["feed_error"] = feed_status.get("last_error") or client.get("last_error")
        state["pair_count"] = len(assets)
        state["candles"] = get_count("count")
        state["ticks"] = get_count("total_ticks")
        payload = dict(state)
        payload["history"] = list(state["history"])
        payload["server_time"] = int(time.time())
        payload["feed"] = feed_status
        return jsonify(payload)

@app.route("/api/scan", methods=["POST"])
def api_scan():
    ok, message = run_scan()
    return jsonify({"ok": ok, "message": message})

def feed_worker():
    global feed
    while True:
        try:
            log.info("Starting market feed for %s", get_assets())
            feed = MultiFeed(assets=get_assets(), periods=[PERIOD], verbose=True)
            feed.start(store)
            while True:
                time.sleep(4)
                status = feed.status()
                with lock:
                    state["connection"] = "CONNECTED" if status.get("connected") else "CONNECTING"
                    state["feed_error"] = status.get("last_error")
        except Exception as exc:
            log.exception("Feed worker failed: %s", exc)
            with lock:
                state["connection"] = "ERROR"
                state["feed_error"] = str(exc)[:180]
                state["message"] = "Market feed unavailable; see Render logs"
            try:
                if feed:
                    feed.stop()
            except Exception:
                pass
            time.sleep(15)

def background_scanner():
    log.info("Background scanner started")
    while True:
        try:
            if state["auto_analysis"]:
                run_scan()
        except Exception:
            log.exception("Background scanner error")
        time.sleep(SCAN_INTERVAL)

def main():
    threading.Thread(target=feed_worker, name="feed-worker", daemon=True).start()
    threading.Thread(target=background_scanner, name="scanner", daemon=True).start()
    log.info("QUOTEX AI ULTRA starting on port %s", PORT)
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False, threaded=True)

if __name__ == "__main__":
    main()
