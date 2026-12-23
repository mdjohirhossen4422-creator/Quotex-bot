import os
import time
import threading
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore
from market_qx_candles import MultiFeed, SYMBOLS
from scan import analyze_pair

app = Flask(__name__)
store = CandleStore()
feed = MultiFeed(
    assets=SYMBOLS,
    periods=[60],
    store=store
)

lock = threading.RLock()
last_signal_candle = {}
signal_history = []

HTML = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QX QUANT</title>
<style>
body{margin:0;background:#080d18;color:#eaf1ff;font-family:Arial}
main{max-width:900px;margin:auto;padding:18px}
h1{text-align:center;color:#51d6ff}
.sub{text-align:center;color:#8fa4c3;margin-bottom:22px}
.status,.card{background:#111c30;border:1px solid #293b58;
border-radius:14px;padding:16px;margin-bottom:14px}
.card h3{color:#7cc9ff;margin:0 0 10px}
.signal{font-size:30px;font-weight:bold;margin:10px 0}
.UP{color:#36e6a0}.DOWN{color:#ff7185}.WAIT{color:#ffc45b}
button{width:100%;padding:16px;border:0;border-radius:12px;
background:#168bd0;color:white;font-weight:bold;font-size:17px}
small{color:#a2b4cf}
</style>
</head>
<body>
<main>
<h1>QX QUANT</h1>
<div class="sub">PREMIUM AI SIGNAL CENTER · M1 OTC</div>
<div class="status" id="status">Loading...</div>
<button onclick="generate()">START / GENERATE SIGNAL</button>
<div id="cards"></div>
</main>
<script>
async function refresh(){
 const r=await fetch('/api/state');
 const d=await r.json();
 document.getElementById('status').innerHTML=
 'Connection: '+d.connection+'<br>'+
 'Total Candles: '+d.total_candles+'<br>'+
 'Live Ticks: 0<br>'+
 'Signals Generated: '+d.signals_generated+
 (d.error?'<br>Error: '+d.error:'');
 let html='';
 for(const [symbol,s] of Object.entries(d.signals)){
  html+=`<div class="card"><h3>${symbol}</h3>
  <div class="signal ${s.signal}">${s.signal}</div>
  Confidence: ${s.confidence}%<br>
  Candles: ${s.candles}<br>
  <small>${s.reason||''}</small></div>`;
 }
 document.getElementById('cards').innerHTML=html;
}
async function generate(){
 await fetch('/api/generate',{method:'POST'});
 await refresh();
}
refresh();
setInterval(refresh,15000);
</script>
</body>
</html>
"""


def build_signals():
    result = {}

    with lock:
        for symbol in SYMBOLS:
            candles = store.get_candles(
                symbol, limit=200,
                completed_only=True
            )

            analysis = analyze_pair(candles)
            candle_time = analysis.get("candle_timestamp")

            if analysis["signal"] in ("UP", "DOWN"):
                if candle_time is not None:
                    if last_signal_candle.get(symbol) == candle_time:
                        analysis = {
                            "signal": "WAIT",
                            "confidence": analysis["confidence"],
                            "reason": "Already signalled this candle"
                        }
                    else:
                        last_signal_candle[symbol] = candle_time
                        signal_history.append({
                            "symbol": symbol,
                            "signal": analysis["signal"],
                            "confidence": analysis["confidence"],
                            "time": int(time.time())
                        })

            analysis["candles"] = len(candles)
            result[symbol] = analysis

    return result


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/api/state")
def state():
    signals = build_signals()

    return jsonify({
        "connection": feed.status,
        "error": feed.last_error,
        "total_candles": store.count(),
        "live_ticks": 0,
        "signals_generated": len(signal_history),
        "signals": signals,
        "last_update": feed.last_update
    })


@app.route("/api/generate", methods=["POST"])
def generate():
    return jsonify({
        "ok": True,
        "signals": build_signals()
    })


@app.route("/api/candles")
def candles():
    from flask import request

    symbol = request.args.get("symbol", SYMBOLS[0])

    if symbol not in SYMBOLS:
        return jsonify({"error": "Unknown symbol"}), 400

    limit = min(500, max(
        1, int(request.args.get("limit", 100))
    ))

    return jsonify({
        "symbol": symbol,
        "candles": store.get_candles(symbol, limit)
    })


@app.route("/health")
def health():
    return jsonify({"ok": True})


feed.start()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.getenv("PORT", "10000")),
        threaded=True
    )