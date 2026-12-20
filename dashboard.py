#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QX QUANT - two-pair OTC M1 signal dashboard. Signal-only, no auto trading."""
from __future__ import annotations
import os, time, threading
from collections import deque
from flask import Flask, jsonify, request, render_template_string
from candle_store import CandleStore, MultiFeed, TARGET_PAIRS
from scan import analyze_pair

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 3
app = Flask(__name__)
store = CandleStore(os.getenv("CANDLE_DB", "data/candles.db"))
feed = MultiFeed(assets=list(TARGET_PAIRS), periods=[PERIOD], store=store,
                 wait_instruments=75, verbose=True, retry_seconds=12)
lock = threading.RLock()
state = {"running": True, "busy": False, "connection": "STARTING",
         "engine": "30 SCANNER + 70 CONFIRMATION", "timeframe": "M1",
         "target_pairs": list(TARGET_PAIRS), "latest": {}, "history": [],
         "scanned": 0, "last_scan": None, "last_error": None}
history = deque(maxlen=100)

def scanner_loop():
    last_candle = {}
    while True:
        try:
            fs = feed.status()
            with lock:
                state["connection"] = fs.get("connection", "DISCONNECTED")
                state["feed"] = fs
                state["busy"] = True
            if fs.get("connected"):
                results = {}
                for asset in TARGET_PAIRS:
                    result = analyze_pair(asset, feed, PERIOD)
                    results[asset] = result
                    ts = result.get("candle_timestamp")
                    # Keep only one history record per completed candle and pair.
                    if result.get("status") == "CONFIRMED" and ts and last_candle.get(asset) != ts:
                        item = dict(result, created_at=int(time.time()))
                        history.appendleft(item)
                        last_candle[asset] = ts
                with lock:
                    state["latest"] = results
                    state["history"] = list(history)
                    state["scanned"] = len(results)
                    state["last_scan"] = int(time.time())
                    state["last_error"] = None
            else:
                with lock:
                    state["last_error"] = fs.get("error") or "Waiting for MarketQX feed"
            with lock: state["busy"] = False
        except Exception as exc:
            with lock:
                state["busy"] = False
                state["last_error"] = f"{type(exc).__name__}: {exc}"
        time.sleep(SCAN_INTERVAL)

threading.Thread(target=scanner_loop, daemon=True, name="QXScanner").start()

PAGE = r"""<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT</title><style>
*{box-sizing:border-box}body{margin:0;background:#0b1220;color:#e8eefc;font:15px Arial,sans-serif}
main{max-width:900px;margin:auto;padding:16px}.top{display:flex;justify-content:space-between;align-items:center;gap:10px}
h1{font-size:23px;margin:8px 0}small,.muted{color:#91a0b9}.status{padding:7px 10px;border-radius:20px;background:#24334b}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:12px;margin-top:16px}
.card{background:#131f32;border:1px solid #263852;border-radius:16px;padding:16px}
.pair{font-size:17px;font-weight:bold}.signal{font-size:38px;font-weight:900;margin:16px 0 6px}
.up{color:#35dc9a}.down{color:#ff657b}.wait{color:#ffd166}.bar{height:8px;background:#263852;border-radius:8px;overflow:hidden;margin:8px 0}
.bar i{display:block;height:100%;background:#46a8ff}.row{display:flex;justify-content:space-between;margin:8px 0}
button{border:0;border-radius:10px;padding:12px 16px;background:#2d83ef;color:white;font-weight:bold}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{text-align:left;padding:9px 5px;border-bottom:1px solid #263852}
</style></head><body><main><div class="top"><div><h1>QUOTEX 100 AI ULTRA</h1><small>30 SCANNER + 70 CONFIRMATION · M1 OTC</small></div><span class="status" id="conn">STARTING</span></div>
<div class="grid" id="pairs"></div><div class="card" style="margin-top:14px"><div class="row"><b>Signal history</b><button onclick="loadState()">Refresh</button></div><div style="overflow:auto"><table><thead><tr><th>Pair</th><th>Signal</th><th>Confidence</th><th>Time</th></tr></thead><tbody id="history"></tbody></table></div></div>
<p class="muted">Signal-only. No auto trading. Confidence is a technical score, not a guarantee.</p></main>
<script>
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function loadState(){try{let s=await(await fetch('/api/state')).json();document.getElementById('conn').textContent=s.connection||'UNKNOWN';
let p=document.getElementById('pairs');p.innerHTML='';for(let name of ['USDBDT_otc','AUDCHF_otc']){let r=(s.latest||{})[name]||{};let d=r.direction||'WAIT';let cls=d==='UP'?'up':d==='DOWN'?'down':'wait';p.innerHTML+=`<section class="card"><div class="pair">${esc(name)}</div><div class="signal ${cls}">${esc(d)}</div><div class="row"><span>Status</span><b>${esc(r.status||'WAIT')}</b></div><div class="row"><span>Confidence</span><b>${Number(r.confidence||0)}%</b></div><div class="bar"><i style="width:${Math.min(100,Number(r.confidence||0))}%"></i></div><div class="row"><span>RSI</span><b>${esc(r.rsi??'--')}</b></div><small>${esc(r.reason||'Waiting for candles')}</small></section>`}
document.getElementById('history').innerHTML=(s.history||[]).slice(0,30).map(x=>`<tr><td>${esc(x.asset)}</td><td>${esc(x.direction)}</td><td>${esc(x.confidence)}%</td><td>${new Date((x.created_at||0)*1000).toLocaleTimeString()}</td></tr>`).join('')||'<tr><td colspan="4">No confirmed signals yet</td></tr>';
}catch(e){document.getElementById('conn').textContent='API ERROR'}}
loadState();setInterval(loadState,3000);
</script></body></html>"""

@app.get("/")
def home():
    return render_template_string(PAGE)

@app.get("/api/state")
def api_state():
    with lock:
        result = dict(state)
    result["storage"] = store.status()
    result["timer_remaining"] = PERIOD - (int(time.time()) % PERIOD)
    return jsonify(result)

@app.get("/health")
def health():
    return jsonify({"ok": True, "service": "QX QUANT", "pairs": list(TARGET_PAIRS)})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)