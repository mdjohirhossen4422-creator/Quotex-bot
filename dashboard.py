import os
import time
import logging
import threading

from flask import Flask, jsonify, render_template_string, request
from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS
from scan import analyze_pair

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("QX")
app = Flask(__name__)

MIN_CANDLES = 13
MAX_CANDLE_AGE_SECONDS = 180
MAX_HISTORY = 500

store = CandleStore()
feed = MultiFeed(assets=SYMBOLS, periods=[60], store=store)

lock = threading.RLock()
last_signal_candle = {}
signal_history = []


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#070b16">
<title>QX QUANT | Premium AI</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#070b16;color:#e9f2ff;font-family:Arial,sans-serif}
header{padding:22px 16px;background:linear-gradient(135deg,#101d36,#091323);border-bottom:1px solid #203653;text-align:center}
.logo{font-size:27px;font-weight:900;letter-spacing:3px;color:#50d9ff}
.tag{color:#8da8c9;font-size:11px;letter-spacing:2px;margin-top:7px}
main{max-width:1050px;margin:auto;padding:16px}
.panel{background:#101a2c;border:1px solid #223957;border-radius:16px;padding:16px;margin-bottom:15px;box-shadow:0 8px 25px #0004}
.panel-title{color:#8da9cc;font-size:11px;letter-spacing:1.5px;margin-bottom:13px;font-weight:bold}
.status-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px}
.stat{background:#0a1425;border:1px solid #1c304d;padding:13px;border-radius:12px;min-width:0}
.stat small{color:#8299b8;font-size:10px}
.stat strong{display:block;margin-top:7px;font-size:17px;color:#54d8ff;overflow-wrap:anywhere}
.market-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}
.market{background:linear-gradient(145deg,#14233b,#0b1425);border:1px solid #263e60;border-radius:15px;padding:15px;min-width:0}
.market-head{display:flex;justify-content:space-between;gap:8px;align-items:center}
.pair{font-size:14px;font-weight:bold;color:#d9eaff;overflow-wrap:anywhere}
.m1{color:#53d8ff;font-size:10px;border:1px solid #24577a;padding:5px 8px;border-radius:20px;white-space:nowrap}
.signal{font-size:30px;font-weight:900;margin:18px 0 10px;letter-spacing:1px}
.UP{color:#29e6a0}.DOWN{color:#ff667e}.WAIT{color:#ffc45d}
.metrics{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:12px}
.metric{background:#091323;padding:10px;border-radius:9px;min-width:0}
.metric small{color:#8299b8;font-size:10px;display:block}
.metric b{display:block;margin-top:5px;font-size:14px;overflow-wrap:anywhere}
.reason{color:#9db2d0;font-size:11px;line-height:1.5;margin-top:13px;min-height:32px;overflow-wrap:anywhere}
button{width:100%;padding:16px;border:0;border-radius:12px;color:#06111f;font-size:15px;font-weight:900;letter-spacing:1px;background:linear-gradient(90deg,#39caff,#38e6b0);cursor:pointer}
button:disabled{opacity:.55}
.note{text-align:center;color:#7189a9;font-size:10px;line-height:1.6;margin:16px 5px}
.good{color:#32e6a2!important}.bad{color:#ff7485!important}
.history-row{display:flex;justify-content:space-between;gap:8px;padding:10px 0;border-bottom:1px solid #20314a;font-size:12px}
footer{text-align:center;color:#526987;padding:20px;font-size:10px}
@media(max-width:520px){main{padding:11px}.market-grid{grid-template-columns:1fr}.logo{font-size:24px}.status-grid{grid-template-columns:1fr 1fr}}
</style>
</head>
<body>
<header>
 <div class="logo">QX QUANT</div>
 <div class="tag">PREMIUM AI SIGNAL CENTER</div>
 <div class="tag">OTC MARKET · M1 · SIGNAL ONLY</div>
</header>
<main>
 <div class="panel">
  <div class="panel-title">MARKET CONNECTION</div>
  <div class="status-grid">
   <div class="stat"><small>CONNECTION</small><strong id="connection">CHECKING</strong></div>
   <div class="stat"><small>TOTAL CANDLES</small><strong id="totalCandles">0</strong></div>
   <div class="stat"><small>LIVE TICKS</small><strong id="liveTicks">0</strong></div>
   <div class="stat"><small>LIVE STREAM</small><strong id="liveStream">CHECKING</strong></div>
  </div>
  <div class="reason" id="feedError">Checking market feed...</div>
 </div>
 <div class="panel">
  <div class="panel-title">AI MARKET ANALYSIS · OTC M1</div>
  <div class="market-grid" id="markets"><div class="reason">Loading market analysis...</div></div>
 </div>
 <div class="panel">
  <div class="panel-title">SIGNAL CONTROL</div>
  <button id="generateBtn" onclick="generateSignal()">GENERATE AI SIGNAL</button>
  <div class="note">SIGNAL ONLY · NO AUTO TRADING · NO BROKER LOGIN</div>
 </div>
 <div class="panel">
  <div class="panel-title">SIGNAL HISTORY</div>
  <div id="history" class="reason">No signal history yet.</div>
 </div>
 <div class="note">QX QUANT does not guarantee profits. Always manage your trading risk.</div>
</main>
<footer>QX QUANT PREMIUM · M1 OTC</footer>
<script>
let busy=false;
function safe(value){
 return String(value ?? '').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
function renderMarkets(signals){
 let html='';
 for(const [symbol,s] of Object.entries(signals||{})){
  const signal=['UP','DOWN','WAIT'].includes(s.signal)?s.signal:'WAIT';
  const score=(s.confidence===null||s.confidence===undefined)?'N/A':safe(s.confidence)+'%';
  html+=`<div class="market">
   <div class="market-head"><div class="pair">${safe(symbol)}</div><div class="m1">M1 OTC</div></div>
   <div class="signal ${signal}">${signal}</div>
   <div class="metrics">
    <div class="metric"><small>AGREEMENT SCORE</small><b>${score}</b></div>
    <div class="metric"><small>CANDLES</small><b>${safe(s.candles??0)}</b></div>
    <div class="metric"><small>RISK LEVEL</small><b>${safe(s.risk_level||'UNKNOWN')}</b></div>
    <div class="metric"><small>TIMEFRAME</small><b>1 MIN</b></div>
   </div>
   <div class="reason">${safe(s.reason||'Waiting for analysis.')}</div>
  </div>`;
 }
 document.getElementById('markets').innerHTML=html||'<div class="reason">No market data available.</div>';
}
async function loadHistory(){
 try{
  const r=await fetch('/api/history');if(!r.ok)return;
  const d=await r.json(),items=d.history||[];
  if(!items.length){document.getElementById('history').textContent='No signal history yet.';return;}
  document.getElementById('history').innerHTML=items.slice(0,8).map(x=>
   `<div class="history-row"><span>${safe(x.symbol)}</span><b class="${safe(x.signal)}">${safe(x.signal)}</b><span>${x.confidence===null?'N/A':safe(x.confidence)+'%'}</span></div>`
  ).join('');
 }catch(e){}
}
async function refresh(){
 try{
  const r=await fetch('/api/state');if(!r.ok)throw new Error('HTTP '+r.status);
  const d=await r.json(),connection=document.getElementById('connection');
  connection.textContent=d.connection||'UNKNOWN';
  connection.className=d.live_stream_available?'good':'';
  document.getElementById('totalCandles').textContent=d.total_candles??0;
  document.getElementById('liveTicks').textContent=d.live_ticks??0;
  document.getElementById('liveStream').textContent=d.live_stream_available?'AVAILABLE':'NOT AVAILABLE';
  const delay=Number(d.delayed_minutes||0);
  let feedText=d.error||('Data mode: '+(d.data_mode||'UNKNOWN'));
  if(delay>0)feedText+=' · '+delay+' MIN DELAY · LIVE SIGNALS DISABLED';
  else if(!d.live_stream_available)feedText+=' · LIVE STREAM UNAVAILABLE';
  document.getElementById('feedError').textContent=feedText;
  renderMarkets(d.signals);loadHistory();
 }catch(e){
  document.getElementById('connection').textContent='ERROR';
  document.getElementById('feedError').textContent='Dashboard API error: '+e.message;
 }
}
async function generateSignal(){
 if(busy)return;busy=true;
 const btn=document.getElementById('generateBtn');btn.disabled=true;btn.textContent='ANALYZING...';
 try{
  const r=await fetch('/api/generate',{method:'POST'});
  if(!r.ok)throw new Error('HTTP '+r.status);
  await refresh();
 }catch(e){alert('Signal request failed: '+e.message);}
 finally{busy=false;btn.disabled=false;btn.textContent='GENERATE AI SIGNAL';}
}
refresh();setInterval(refresh,15000);
</script>
</body>
</html>
"""


def _wait(reason, candle_count=0):
    return {
        "signal": "WAIT",
        "confidence": None,
        "risk_level": "HIGH",
        "strength": "WAIT",
        "candles": int(candle_count),
        "reason": reason
    }


def _feed_is_live(feed_state):
    """Only permit signals when the provider explicitly reports true live data."""
    try:
        return (
            feed_state.get("live_stream_available") is True
            and int(feed_state.get("delayed_minutes", 0) or 0) == 0
        )
    except (TypeError, ValueError):
        return False


def build_signals():
    results = {}
    feed_state = feed.get_status() or {}

    # OTCFeed currently supplies delayed REST candles, not a live M1 stream.
    # Never turn delayed data into a current UP/DOWN trading signal.
    if not _feed_is_live(feed_state):
        delay = feed_state.get("delayed_minutes")
        if delay is None:
            reason = "LIVE DATA NOT AVAILABLE — WAIT"
        elif int(delay or 0) > 0:
            reason = f"DELAYED REST DATA ({int(delay)} MIN) — LIVE SIGNALS DISABLED"
        else:
            reason = "LIVE STREAM NOT CONFIRMED — WAIT"

        for symbol in SYMBOLS:
            try:
                count = len(store.get_candles(symbol, limit=500, completed_only=True))
            except Exception:
                count = 0
            results[symbol] = _wait(reason, count)
        return results

    with lock:
        for symbol in SYMBOLS:
            try:
                candles = store.get_candles(
                    symbol, limit=200, completed_only=True
                )
                if len(candles) < MIN_CANDLES:
                    results[symbol] = _wait(
                        f"Need at least {MIN_CANDLES} completed candles; got {len(candles)}",
                        len(candles)
                    )
                    continue

                latest = int(candles[-1]["timestamp"])
                age = int(time.time()) - latest
                if age < 0 or age > MAX_CANDLE_AGE_SECONDS:
                    results[symbol] = _wait(
                        f"Live candle data is stale ({age} seconds old)",
                        len(candles)
                    )
                    continue

                analysis = analyze_pair(candles)
                if not isinstance(analysis, dict):
                    raise ValueError("Scanner returned invalid result")

                analysis = dict(analysis)
                signal = analysis.get("signal", "WAIT")
                if signal not in ("UP", "DOWN", "WAIT"):
                    signal = "WAIT"
                analysis["signal"] = signal
                analysis["candles"] = len(candles)
                analysis.setdefault("confidence", None)
                analysis.setdefault("risk_level", "HIGH")

                candle_time = analysis.get("candle_timestamp")
                if signal in ("UP", "DOWN"):
                    if candle_time is None:
                        analysis["signal"] = "WAIT"
                        analysis["reason"] = "Signal candle timestamp missing."
                    elif last_signal_candle.get(symbol) == candle_time:
                        analysis["signal"] = "WAIT"
                        analysis["reason"] = "Already checked this M1 candle; waiting for next candle."
                    else:
                        last_signal_candle[symbol] = candle_time
                        signal_history.append({
                            "symbol": symbol,
                            "signal": signal,
                            "confidence": analysis.get("confidence"),
                            "timestamp": int(time.time()),
                            "candle_timestamp": candle_time
                        })
                        if len(signal_history) > MAX_HISTORY:
                            del signal_history[:-MAX_HISTORY]

                results[symbol] = analysis

            except Exception as exc:
                log.exception("Analysis failed for %s", symbol)
                results[symbol] = _wait("Analysis error: " + str(exc))

    return results


@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    return response


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/api/state")
def api_state():
    try:
        feed_state = feed.get_status() or {}
        signals = build_signals()
        return jsonify({
            "connection": feed_state.get("status", "UNKNOWN"),
            "error": feed_state.get("last_error", ""),
            "total_candles": store.count(),
            "live_ticks": feed_state.get("live_ticks", 0),
            "live_stream_available": feed_state.get("live_stream_available", False),
            "delayed_minutes": feed_state.get("delayed_minutes"),
            "data_mode": feed_state.get("data_mode", "UNKNOWN"),
            "otcharts_status": feed_state.get("otcharts_status", "UNKNOWN"),
            "signals_generated": len(signal_history),
            "signals": signals,
            "last_update": feed_state.get("last_update"),
            "last_request": feed_state.get("last_request"),
            "last_saved": feed_state.get("last_saved", 0),
            "retry_after": feed_state.get("retry_after", 0),
            "poll_seconds": feed_state.get("poll_seconds", 0)
        })
    except Exception as exc:
        log.exception("Dashboard state failed")
        return jsonify({
            "error": str(exc),
            "connection": "ERROR",
            "total_candles": 0,
            "live_ticks": 0,
            "live_stream_available": False,
            "signals": {}
        }), 500


@app.route("/api/generate", methods=["POST"])
def api_generate():
    try:
        signals = build_signals()
        return jsonify({
            "ok": True,
            "signals": signals,
            "signals_generated": len(signal_history)
        })
    except Exception as exc:
        log.exception("Signal generation failed")
        return jsonify({"ok": False, "error": str(exc)}), 500


@app.route("/api/history")
def api_history():
    with lock:
        return jsonify({
            "count": len(signal_history),
            "history": list(reversed(signal_history))
        })


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", SYMBOLS[0])
    if symbol not in SYMBOLS:
        return jsonify({"error": "Unknown symbol"}), 400

    try:
        limit = min(500, max(1, int(request.args.get("limit", 100))))
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid limit"}), 400

    try:
        data = store.get_candles(
            symbol, limit=limit, completed_only=False
        )
        return jsonify({"symbol": symbol, "count": len(data), "candles": data})
    except Exception as exc:
        log.exception("Candle read failed for %s", symbol)
        return jsonify({"error": str(exc)}), 500


@app.route("/api/feed")
def api_feed():
    return jsonify(feed.get_status())


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "connection": feed.get_status().get("status", "UNKNOWN"),
        "time": int(time.time())
    })


feed.start()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.getenv("PORT", "10000")),
        threaded=True
    )
