#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - STABLE M1 OTC DASHBOARD
Dashboard/API layer for the existing candle_store.py and scan.py.

Expected existing interfaces:
  from candle_store import CandleStore, MultiFeed
  from scan import analyze_pair

Signal-only. No broker login and no auto trading.
Accuracy is calculated only from signals that have a later candle available.
"""

from __future__ import annotations

import os
import time
import json
import threading
import traceback
from collections import deque
from datetime import datetime, timezone

from flask import Flask, jsonify, request, render_template_string

from candle_store import CandleStore, MultiFeed
from scan import analyze_pair

PORT = int(os.getenv("PORT", "10000"))
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
PERIOD = 60
SCAN_INTERVAL = max(3, int(os.getenv("SCAN_INTERVAL", "5")))
TARGETS = ["AUDCHF_otc", "USDBDT_otc"]
MAX_HISTORY = 100

app = Flask(__name__)
lock = threading.RLock()

store = CandleStore(DB_PATH)
# MultiFeed starts its own worker thread. Do NOT call feed.run().
feed = MultiFeed(
    assets=None,
    periods=[PERIOD],
    store=store,
    wait_instruments=75,
    verbose=True,
    retry_seconds=12,
)

state = {
    "running": True,
    "busy": False,
    "connection": "STARTING",
    "engine": "30 SCANNER + 70 CONFIRMATION",
    "timeframe": "M1",
    "sensor_count": 100,
    "scanner_count": 30,
    "confirmation_count": 70,
    "pairs": [],
    "pair_count": 0,
    "ticks": 0,
    "candles": 0,
    "scanned": 0,
    "ready": 0,
    "waiting": 0,
    "last_scan": None,
    "last_error": None,
    "selected_asset": TARGETS[0],
    "latest": {},
    "history": [],
    "accuracy": {"settled": 0, "wins": 0, "losses": 0, "rate": None},
}

# Internal records for honest next-candle outcome checking.
pending = deque(maxlen=500)
settled_ids = set()


def _json_safe(value):
    try:
        json.dumps(value)
        return value
    except Exception:
        if isinstance(value, dict):
            return {str(k): _json_safe(v) for k, v in value.items()}
        if isinstance(value, (list, tuple, deque)):
            return [_json_safe(v) for v in value]
        return str(value)


def _get_candles(asset, limit=5):
    try:
        rows = feed.get_candles(asset, PERIOD, limit)
        if rows is None:
            rows = store.get_candles(asset, PERIOD, limit)
        return list(rows or [])
    except Exception:
        try:
            return list(store.get_candles(asset, PERIOD, limit) or [])
        except Exception:
            return []


def _candle_values(row):
    """Read common candle formats without assuming one exact DB schema."""
    if isinstance(row, dict):
        def pick(*keys):
            for key in keys:
                if row.get(key) is not None:
                    return row.get(key)
            return None
        ts = pick("time", "timestamp", "from", "at", "start")
        close = pick("close", "c")
        return ts, close
    if isinstance(row, (list, tuple)):
        # Common [timestamp, open, close, high, low, ...] / OHLC layouts.
        if len(row) >= 6:
            return row[0], row[2]
        if len(row) >= 5:
            return row[0], row[4]
    return None, None


def _direction(result):
    if not isinstance(result, dict):
        return "WAIT"
    raw = result.get("direction") or result.get("signal") or result.get("type")
    raw = str(raw or "").upper()
    if "UP" in raw or "CALL" in raw:
        return "UP"
    if "DOWN" in raw or "PUT" in raw:
        return "DOWN"
    return "WAIT"


def _status(result, direction):
    raw = str(result.get("status", "")).upper() if isinstance(result, dict) else ""
    if raw in ("CONFIRMED", "PREVIEW", "WAIT"):
        return raw
    if direction == "WAIT":
        return "WAIT"
    return "PREVIEW"


def _number(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _update_accuracy():
    wins = sum(1 for item in state["history"] if item.get("outcome") == "WIN")
    losses = sum(1 for item in state["history"] if item.get("outcome") == "LOSS")
    total = wins + losses
    state["accuracy"] = {
        "settled": total,
        "wins": wins,
        "losses": losses,
        "rate": round(100 * wins / total, 1) if total else None,
    }


def _settle_pending(asset, candles):
    if not candles:
        return
    ts, close = _candle_values(candles[-1])
    if close is None:
        return
    close = _number(close, None)
    if close is None:
        return

    for item in list(pending):
        if item["asset"] != asset or item["id"] in settled_ids:
            continue
        # Settle only when a later candle than the signal candle is observed.
        signal_ts = item.get("candle_time")
        if signal_ts is not None and ts is not None:
            try:
                if float(ts) <= float(signal_ts):
                    continue
            except (TypeError, ValueError):
                if str(ts) == str(signal_ts):
                    continue
        entry = item.get("entry_close")
        if entry is None:
            continue
        direction = item["direction"]
        outcome = "WIN" if (
            (direction == "UP" and close > entry) or
            (direction == "DOWN" and close < entry)
        ) else "LOSS"
        with lock:
            item["outcome"] = outcome
            item["exit_close"] = close
            item["settled_at"] = datetime.now(timezone.utc).isoformat()
            settled_ids.add(item["id"])
            state["history"].insert(0, item.copy())
            del state["history"][MAX_HISTORY:]
            _update_accuracy()


def _record_signal(asset, result, candles):
    direction = _direction(result)
    status = _status(result, direction)
    confidence = _number(result.get("confidence", 0), 0) if isinstance(result, dict) else 0
    if confidence <= 1:
        confidence *= 100

    candle_ts, entry_close = _candle_values(candles[-1]) if candles else (None, None)
    entry_close = _number(entry_close, None) if entry_close is not None else None

    record = {
        "id": f"{asset}-{int(time.time() * 1000)}",
        "asset": asset,
        "direction": direction,
        "status": status,
        "confidence": round(confidence, 1),
        "scanner_up": result.get("scanner_up") if isinstance(result, dict) else None,
        "scanner_down": result.get("scanner_down") if isinstance(result, dict) else None,
        "confirmation_up": result.get("confirmation_up") if isinstance(result, dict) else None,
        "confirmation_down": result.get("confirmation_down") if isinstance(result, dict) else None,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "candle_time": candle_ts,
        "entry_close": entry_close,
        "outcome": "PENDING",
        "note": "PREVIEW/CONFIRMED is not a win guarantee.",
    }

    with lock:
        state["latest"][asset] = record
        if direction != "WAIT" and entry_close is not None:
            pending.append(record.copy())
    return record


def _feed_status():
    try:
        info = feed.status()
        if not isinstance(info, dict):
            info = {}
        return info
    except Exception as exc:
        return {"connection": "UNKNOWN", "error": str(exc)}


def scanner_loop():
    while True:
        try:
            fs = _feed_status()
            assets = fs.get("assets") or fs.get("pairs") or getattr(feed, "assets", None) or []
            assets = list(dict.fromkeys(list(assets) + TARGETS))
            pair_count = len(assets)
            ticks = fs.get("ticks", fs.get("tick_count", 0))
            candle_count = fs.get("candles", fs.get("candle_count", 0))

            with lock:
                state["connection"] = str(
                    fs.get("connection") or fs.get("status") or
                    ("CONNECTED" if pair_count else "CONNECTING")
                ).upper()
                state["pairs"] = assets
                state["pair_count"] = pair_count
                state["ticks"] = ticks
                state["candles"] = candle_count
                state["busy"] = True

            ready = waiting = scanned = 0
            for asset in assets:
                candles = _get_candles(asset, 12)
                _settle_pending(asset, candles)
                if len(candles) >= 8:
                    ready += 1
                else:
                    waiting += 1
                try:
                    result = analyze_pair(asset, feed, period=PERIOD)
                    if not isinstance(result, dict):
                        result = {"direction": "WAIT", "status": "WAIT", "detail": str(result)}
                    record = _record_signal(asset, result, candles)
                    scanned += 1
                    with lock:
                        state["latest"][asset] = record
                except Exception as exc:
                    with lock:
                        state["last_error"] = f"{asset}: {exc}"
            with lock:
                state["scanned"] = scanned
                state["ready"] = ready
                state["waiting"] = waiting
                state["last_scan"] = datetime.now(timezone.utc).isoformat()
                state["busy"] = False
                state["last_error"] = None if scanned else state["last_error"]
        except Exception:
            with lock:
                state["busy"] = False
                state["last_error"] = traceback.format_exc()[-2500:]
        time.sleep(SCAN_INTERVAL)


@app.get("/")
def home():
    return render_template_string(HTML)


@app.get("/health")
def health():
    return jsonify({"ok": True, "service": "QX QUANT", "timeframe": "M1"})


@app.get("/api/state")
def api_state():
    with lock:
        payload = dict(state)
        payload["latest"] = dict(state["latest"])
        payload["history"] = list(state["history"])
        payload["accuracy"] = dict(state["accuracy"])
    return jsonify(_json_safe(payload))


@app.get("/api/analyze")
def api_analyze():
    asset = request.args.get("asset", TARGETS[0])
    if not asset.endswith("_otc"):
        return jsonify({"error": "Only OTC assets are supported"}), 400
    candles = _get_candles(asset, 12)
    try:
        result = analyze_pair(asset, feed, period=PERIOD)
        record = _record_signal(asset, result, candles)
        return jsonify(_json_safe(record))
    except Exception as exc:
        return jsonify({"error": str(exc), "asset": asset}), 500


@app.post("/api/select")
def api_select():
    data = request.get_json(silent=True) or {}
    asset = str(data.get("asset", TARGETS[0]))
    if not asset.endswith("_otc"):
        return jsonify({"error": "Only OTC assets are supported"}), 400
    with lock:
        state["selected_asset"] = asset
    return jsonify({"ok": True, "selected_asset": asset})


@app.post("/api/pause")
def api_pause():
    with lock:
        state["running"] = not state["running"]
        value = state["running"]
    return jsonify({"running": value})


HTML = r"""
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT • M1 OTC</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#080d18;color:#eaf0ff;font-family:Arial,sans-serif}
main{max-width:1050px;margin:auto;padding:16px}.top{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}
h1{font-size:22px;margin:5px 0}.muted{color:#91a0ba;font-size:12px}.pill{padding:7px 10px;border-radius:20px;background:#17243a;font-size:12px}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px;margin-top:14px}
.card{background:#111b2d;border:1px solid #25344d;border-radius:14px;padding:15px;min-width:0}
.big{font-size:42px;font-weight:900;text-align:center;padding:20px 0}.up{color:#39dc9a}.down{color:#ff657b}.wait{color:#ffd166}
select,button{background:#1b2a42;color:#fff;border:1px solid #3a4d6b;border-radius:10px;padding:12px;font-size:14px}
button{cursor:pointer;font-weight:bold}.primary{background:#176b55;border:0;width:100%;margin-top:10px}
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}.stat{background:#0c1423;border-radius:10px;padding:10px;text-align:center}
.stat b{display:block;font-size:20px;margin-bottom:4px}.stat small{color:#91a0ba}
table{width:100%;border-collapse:collapse;font-size:12px}td,th{padding:9px 5px;border-bottom:1px solid #26344a;text-align:left}
.tag{padding:4px 7px;border-radius:7px;background:#23344d}.footer{margin:15px 0;color:#8492aa;font-size:11px;line-height:1.5}
@media(max-width:650px){main{padding:10px}.grid{grid-template-columns:1fr}.stats{grid-template-columns:repeat(2,1fr)}h1{font-size:19px}.big{font-size:38px}}
</style></head>
<body><main>
<div class="top"><div><h1>⚡ QX QUANT ULTRA</h1><div class="muted">30 SCANNER + 70 CONFIRMATION • OTC M1</div></div><div class="pill" id="connection">CONNECTING</div></div>
<div class="grid">
<section class="card">
<div class="muted">SELECT OTC PAIR</div>
<select id="asset" style="width:100%;margin-top:8px"><option>AUDCHF_otc</option><option>USDBDT_otc</option></select>
<div class="big wait" id="signal">WAIT</div>
<div style="text-align:center" class="muted" id="signalMeta">Waiting for candle data…</div>
<button class="primary" onclick="analyze()">⭐ START / GENERATE SIGNAL</button>
</section>
<section class="card">
<div class="muted">LIVE SYSTEM STATUS</div><div class="stats" style="margin-top:12px">
<div class="stat"><b id="pairs">0</b><small>OTC PAIRS</small></div>
<div class="stat"><b id="ticks">0</b><small>TICKS</small></div>
<div class="stat"><b id="candles">0</b><small>CANDLES</small></div>
<div class="stat"><b id="ready">0</b><small>READY PAIRS</small></div>
</div>
<div class="muted" style="margin-top:12px">SCANNED: <span id="scanned">0</span> · WAITING: <span id="waiting">0</span></div>
<div class="muted" style="margin-top:7px">ENGINE: 100 SENSOR ADAPTIVE HYBRID</div>
</section>
<section class="card">
<b>REAL OUTCOME TRACKER</b><div class="stats" style="margin-top:12px">
<div class="stat"><b id="rate">—</b><small>WIN RATE</small></div>
<div class="stat"><b id="settled">0</b><small>SETTLED</small></div>
<div class="stat"><b id="wins">0</b><small>WINS</small></div>
<div class="stat"><b id="losses">0</b><small>LOSSES</small></div>
</div><div class="muted" style="margin-top:10px">Accuracy uses recorded signals with a later candle available. It is not a prediction guarantee.</div>
</section>
<section class="card">
<b>RECENT SIGNALS</b><div style="overflow:auto;margin-top:8px"><table><thead><tr><th>PAIR</th><th>SIGNAL</th><th>CONF.</th><th>STATUS</th><th>RESULT</th></tr></thead><tbody id="history"><tr><td colspan="5">No signals yet</td></tr></tbody></table></div>
</section>
</div>
<div class="footer">SIGNAL ONLY • NO AUTO TRADING • Confidence is not a guarantee. M1 candles are required for analysis. If candle count stays at 0, the feed-to-candle storage module must be fixed; dashboard changes alone cannot create valid market data.</div>
</main>
<script>
const $=id=>document.getElementById(id);
function fmt(v){return Number(v||0).toLocaleString()}
async function analyze(){
 const asset=$('asset').value;
 $('signal').textContent='SCANNING…';$('signal').className='big wait';
 try{await fetch('/api/select',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({asset})});
 const r=await fetch('/api/analyze?asset='+encodeURIComponent(asset));const d=await r.json();
 if(d.error)throw Error(d.error);showSignal(d);
 }catch(e){$('signal').textContent='WAIT';$('signalMeta').textContent=e.message}
}
function showSignal(d){
 const s=d.direction||'WAIT';$('signal').textContent=s;$('signal').className='big '+(s==='UP'?'up':s==='DOWN'?'down':'wait');
 $('signalMeta').textContent=(d.status||'WAIT')+' • Confidence '+(d.confidence??0)+'% • '+d.asset;
}
async function refresh(){
 try{
 const r=await fetch('/api/state');const d=await r.json();
 $('connection').textContent=d.connection||'UNKNOWN';$('pairs').textContent=fmt(d.pair_count);
 $('ticks').textContent=fmt(d.ticks);$('candles').textContent=fmt(d.candles);$('ready').textContent=fmt(d.ready);
 $('scanned').textContent=fmt(d.scanned);$('waiting').textContent=fmt(d.waiting);
 const a=d.accuracy||{};$('rate').textContent=a.rate==null?'—':a.rate+'%';
 $('settled').textContent=fmt(a.settled);$('wins').textContent=fmt(a.wins);$('losses').textContent=fmt(a.losses);
 const asset=$('asset').value;const latest=(d.latest||{})[asset];if(latest)showSignal(latest);
 const rows=d.history||[];$('history').innerHTML=rows.length?rows.slice(0,15).map(x=>`<tr><td>${x.asset}</td><td class="${x.direction==='UP'?'up':x.direction==='DOWN'?'down':'wait'}">${x.direction}</td><td>${x.confidence}%</td><td><span class="tag">${x.status}</span></td><td>${x.outcome||'PENDING'}</td></tr>`).join(''):'<tr><td colspan="5">No settled signals yet</td></tr>';
 }catch(e){$('connection').textContent='API ERROR'}
}
$('asset').addEventListener('change',refresh);refresh();setInterval(refresh,3000);
</script></body></html>
"""

if __name__ == "__main__":
    print("QX QUANT STABLE M1 DASHBOARD STARTED")
    print(f"Database: {DB_PATH} | Port: {PORT}")
    threading.Thread(target=scanner_loop, daemon=True, name="qx-scanner").start()
    app.run(host="0.0.0.0", port=PORT, debug=False, threaded=True)