#!/usr/bin/env python3
"""QX QUANT mobile dashboard. Signal-only; never places trades."""
import os
import time
import threading
import logging
from flask import Flask, jsonify, render_template_string, request
from candle_store import CandleStore
from market_qx_candles import MultiFeed, VENUE
import scan

PORT = int(os.getenv("PORT", "10000"))
DB = os.getenv("CANDLE_DB", "data/candles.db")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("QX_DASH")

app = Flask(__name__)
store = CandleStore(DB)
feed = MultiFeed(store)
lock = threading.RLock()
scan_lock = threading.Lock()

state = {
    "service": "QX QUANT",
    "connection": "STARTING",
    "venue": VENUE,
    "feed_error": None,
    "candles": 0,
    "ticks": 0,
    "last_update": None,
    "markets": {},
    "catalogue": [],
    "selected_symbol": None,
    "api_keys": {
        "GEMINI_API_KEY": bool(os.getenv("GEMINI_API_KEY")),
        "GROQ_API_KEY": bool(os.getenv("GROQ_API_KEY")),
        "MISTRAL_API_KEY": bool(os.getenv("MISTRAL_API_KEY")),
        "OPENROUTER_API_KEY": bool(os.getenv("OPENROUTER_API_KEY")),
        "OTCHARTS_API_KEY": bool(os.getenv("OTCHARTS_API_KEY")),
    },
    "busy": False,
    "last_scan": None,
}

# Friendly labels are used only when a matching instrument actually exists
# in the live API catalogue. No synthetic market symbols are added.
PREFERRED_LABELS = {
    "AUDCHFOTC": "AUDCHF OTC",
    "AUDCHF": "AUD/CHF",
    "USDBDT": "USD/BDT",
}


def symbol_key(value):
    return "".join(ch for ch in str(value or "").upper() if ch.isalnum())


def friendly_symbol(symbol):
    key = symbol_key(symbol)
    return PREFERRED_LABELS.get(key, str(symbol))


def initialize():
    try:
        feed.start()
        # Wait briefly for the first successful fetch or a clear feed error.
        for _ in range(30):
            if getattr(feed, "error", None) or getattr(feed, "last_update", None):
                break
            time.sleep(1)

        symbols = list(getattr(feed, "symbols", []) or [])
        with lock:
            state["feed_error"] = getattr(feed, "error", None)
            state["connection"] = (
                "CONNECTED" if getattr(feed, "last_update", None)
                else "ERROR" if getattr(feed, "error", None)
                else "WAITING"
            )
            state["catalogue"] = symbols
            state["candles"] = store.get_candle_count()
            state["ticks"] = store.get_tick_count()
            state["last_update"] = getattr(feed, "last_update", None)
            for symbol in symbols:
                state["markets"].setdefault(
                    symbol,
                    {
                        "signal": "WAIT",
                        "status": "WAIT",
                        "confidence": 0,
                        "candles": 0,
                        "reason": "Press START to analyze this market.",
                    },
                )
        log.info(
            "Dashboard initialized: venue=%s symbols=%s candles=%s ticks=%s",
            VENUE, len(symbols), store.get_candle_count(), store.get_tick_count()
        )
    except Exception as exc:
        log.exception("Feed initialization failed")
        with lock:
            state["connection"] = "ERROR"
            state["feed_error"] = str(exc)


def refresh_state():
    with lock:
        state["candles"] = store.get_candle_count()
        state["ticks"] = store.get_tick_count()
        state["feed_error"] = getattr(feed, "error", None)
        state["last_update"] = getattr(feed, "last_update", None)
        state["catalogue"] = list(getattr(feed, "symbols", []) or [])
        state["connection"] = (
            "CONNECTED" if state["last_update"]
            else "ERROR" if state["feed_error"]
            else "WAITING"
        )
        return dict(state)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "QX QUANT",
        "python": os.sys.version.split()[0],
    })


@app.route("/api/state")
def api_state():
    return jsonify(refresh_state())


@app.route("/api/catalog")
def api_catalog():
    current = refresh_state()
    return jsonify({"symbols": current["catalogue"], "venue": VENUE})


@app.route("/api/generate", methods=["POST"])
def generate():
    if not scan_lock.acquire(blocking=False):
        return jsonify({"success": False, "error": "A scan is already running."}), 409

    try:
        body = request.get_json(silent=True) or {}
        symbol = body.get("symbol")
        symbols = list(getattr(feed, "symbols", []) or [])

        if not symbols:
            return jsonify({
                "success": False,
                "error": getattr(feed, "error", None)
                         or "No market symbols received from OTCharts yet.",
            }), 503

        if symbol and symbol not in symbols:
            return jsonify({"success": False, "error": "Selected market is not in the live API catalogue."}), 400

        targets = [symbol] if symbol else symbols
        with lock:
            state["busy"] = True

        results = {}
        for pair in targets:
            try:
                rows = store.get_candles(
                    pair, limit=180, period=60, completed_only=True
                )
                if not rows:
                    results[pair] = {
                        "signal": "WAIT",
                        "status": "WAIT",
                        "confidence": 0,
                        "candles": 0,
                        "reason": "No completed M1 candles are available for this market.",
                    }
                    continue

                analysis = scan.analyze(rows, market=pair, use_ai=True)
                if not isinstance(analysis, dict):
                    analysis = {
                        "signal": "WAIT",
                        "status": "WAIT",
                        "confidence": 0,
                        "candles": len(rows),
                        "reason": "Analyzer returned an unsupported response.",
                    }
                analysis.setdefault("candles", len(rows))
                results[pair] = analysis
            except Exception as exc:
                log.exception("Analysis failed for %s", pair)
                results[pair] = {
                    "signal": "WAIT",
                    "status": "ERROR",
                    "confidence": 0,
                    "reason": str(exc),
                }

        with lock:
            state["markets"].update(results)
            state["selected_symbol"] = symbol
            state["last_scan"] = time.time()

        return jsonify({
            "success": True,
            "results": results,
            "note": "Signal only. No automatic trades are placed.",
        })
    except Exception as exc:
        log.exception("Generate endpoint failed")
        return jsonify({"success": False, "error": str(exc)}), 500
    finally:
        with lock:
            state["busy"] = False
        scan_lock.release()


HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#071426">
<title>QUOTEX 100 AI ULTRA</title>
<style>
:root{color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;background:#061222;color:#eef7ff;font-family:Arial,sans-serif}
header{text-align:center;padding:22px 14px 15px;background:linear-gradient(140deg,#0a2540,#071426);border-bottom:1px solid #1c3b58}
h1{margin:0;color:#27d9ff;font-size:clamp(22px,6vw,30px);letter-spacing:.4px}
.subtitle{margin-top:7px;color:#a8bfd3;font-size:12px;letter-spacing:1px}
main{width:min(100%,760px);margin:auto;padding:14px}
.panel{background:#10243b;border:1px solid #23415e;border-radius:16px;padding:14px;margin:12px 0;box-shadow:0 8px 22px #0002}
.status-grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.stat-label{font-size:11px;color:#9fb6ca;text-transform:uppercase;letter-spacing:.5px}
.stat-value{font-size:19px;font-weight:800;margin-top:5px;overflow-wrap:anywhere}
.feed-good{color:#35e6a0}.feed-bad{color:#ff7385}.feed-wait{color:#ffd166}
label{display:block;font-size:12px;color:#b9cde0;margin:17px 2px 7px}
select{width:100%;padding:16px 13px;border:1px solid #36536e;border-radius:13px;background:#f5f8fc;color:#102238;font-size:17px;font-weight:700}
.action{width:100%;border:0;border-radius:15px;padding:19px 12px;margin-top:13px;background:linear-gradient(90deg,#087de0,#06a8e9);color:white;font-size:19px;font-weight:900;box-shadow:0 6px 18px #007ac744}
.action:disabled{opacity:.55}
.signal-panel{text-align:center;padding:18px 13px}
.signal-heading{font-size:12px;color:#a8bfd3;letter-spacing:1px}
.direction-grid{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin:14px 0}
.direction{border-radius:15px;padding:17px 5px 15px;font-size:clamp(28px,8vw,42px);font-weight:900;line-height:1.1;border:2px solid transparent;opacity:.55}
.direction small{display:block;font-size:11px;margin-top:8px;letter-spacing:1px}
.up{background:#073e35;color:#36f0b0;border-color:#0b8c6c}
.down{background:#4a1d2b;color:#ff8295;border-color:#b43b58}
.direction.active{opacity:1;box-shadow:0 0 20px #ffffff16;transform:translateY(-1px)}
.wait{color:#ffd166;font-size:34px;font-weight:900;margin:15px 0}
.meta{font-size:13px;color:#b7cadd;line-height:1.8;overflow-wrap:anywhere}
.reason{font-size:12px;color:#a9bfd2;margin-top:8px;line-height:1.5}
.error{display:none;background:#421f2b;border:1px solid #8d3b50;color:#ffd6dd;border-radius:12px;padding:12px;font-size:12px;line-height:1.5;overflow-wrap:anywhere;margin:10px 0}
.section-title{font-size:13px;color:#39d9ff;font-weight:800;letter-spacing:.7px;margin:0 0 12px}
.market-card{background:#0b1b2e;border:1px solid #263f59;border-radius:12px;padding:13px;margin-top:9px}
.market-name{font-weight:800;font-size:15px}
.market-line{font-size:12px;color:#b5c9dc;margin-top:7px;line-height:1.5}
.note{font-size:11px;color:#a9bfd2;line-height:1.6;text-align:center;padding:12px 5px}
@media(max-width:360px){main{padding:9px}.panel{padding:11px}.stat-value{font-size:17px}.action{font-size:17px}}
</style>
</head>
<body>
<header>
  <h1>QUOTEX 100 AI ULTRA</h1>
  <div class="subtitle">OTC M1 • ADAPTIVE SIGNAL CENTER • SIGNAL ONLY</div>
</header>
<main>
  <section class="panel status-grid">
    <div><div class="stat-label">Feed status</div><div class="stat-value feed-wait" id="conn">STARTING</div></div>
    <div><div class="stat-label">Venue</div><div class="stat-value" id="venue">-</div></div>
    <div><div class="stat-label">Candles</div><div class="stat-value" id="candles">0</div></div>
    <div><div class="stat-label">Ticks</div><div class="stat-value" id="ticks">0</div></div>
  </section>

  <section class="panel">
    <div class="section-title">SELECT MARKET PAIR</div>
    <label for="pair">Available OTCharts instruments</label>
    <select id="pair"><option value="">All available markets</option></select>
    <button class="action" id="go" onclick="generate()">⭐ START / GENERATE SIGNAL</button>
    <div class="meta" id="actionStatus">Choose a pair and press START.</div>
  </section>

  <section class="panel signal-panel">
    <div class="signal-heading" id="signalHeading">LATEST SIGNAL</div>
    <div class="direction-grid">
      <div class="direction up" id="upBox">↑ UP<small>CALL</small></div>
      <div class="direction down" id="downBox">↓ DOWN<small>PUT</small></div>
    </div>
    <div class="wait" id="signal">WAITING</div>
    <div class="meta" id="signalPair">No analysis yet</div>
    <div class="meta" id="confidence">Confidence: --</div>
    <div class="meta" id="agreement">Agreement: --</div>
    <div class="reason" id="reason">Press START after market data is available.</div>
  </section>

  <div class="error" id="error"></div>

  <section class="panel">
    <div class="section-title">MARKET ANALYSIS</div>
    <div id="cards"><div class="meta">Waiting for market data...</div></div>
  </section>

  <div class="note">
    M1 timeframe • Signal only • No automatic trading.<br>
    Pair options are taken from the connected API catalogue. A pair is shown only if the API actually provides it.<br>
    AI opinions and technical indicators are not guarantees. Confidence is not a guaranteed win rate.
  </div>
</main>
<script>
let currentState=null;
function friendly(s){
 const k=String(s||'').toUpperCase().replace(/[^A-Z0-9]/g,'');
 if(k==='AUDCHFOTC')return 'AUDCHF OTC';
 if(k==='AUDCHF')return 'AUD / CHF';
 if(k==='USDBDT')return 'USD / BDT';
 return s;
}
function pct(v){
 let n=Number(v??0);if(!Number.isFinite(n))return '--';
 if(n<=1)n*=100;return n.toFixed(1)+'%';
}
function setSignal(item,symbol){
 const sig=String(item?.signal||item?.direction||'WAIT').toUpperCase();
 const up=sig==='UP'||sig==='CALL', down=sig==='DOWN'||sig==='PUT';
 document.getElementById('upBox').classList.toggle('active',up);
 document.getElementById('downBox').classList.toggle('active',down);
 document.getElementById('signal').textContent=up?'↑ UP':down?'↓ DOWN':'WAIT';
 document.getElementById('signal').style.color=up?'#36f0b0':down?'#ff8295':'#ffd166';
 document.getElementById('signalPair').textContent=symbol?friendly(symbol):'No market selected';
 document.getElementById('confidence').textContent='Confidence: '+(item?.confidence===undefined?'--':pct(item.confidence));
 document.getElementById('agreement').textContent='Agreement: '+(item?.agreement===undefined?'--':pct(item.agreement));
 document.getElementById('reason').textContent=item?.reason||'No confirmed direction. Wait for sufficient completed M1 candles.';
}
function renderCards(markets){
 const root=document.getElementById('cards');root.innerHTML='';
 const entries=Object.entries(markets||{});
 if(!entries.length){root.textContent='No analysis results yet.';return;}
 entries.forEach(([symbol,v])=>{
  const card=document.createElement('div');card.className='market-card';
  const name=document.createElement('div');name.className='market-name';name.textContent=friendly(symbol);card.appendChild(name);
  const line=document.createElement('div');line.className='market-line';
  line.textContent='Signal: '+(v.signal||'WAIT')+' • Status: '+(v.status||'WAIT')+' • Confidence: '+pct(v.confidence);
  card.appendChild(line);
  const detail=document.createElement('div');detail.className='market-line';
  detail.textContent='Candles: '+(v.candles??'--')+' • Votes: '+(v.sensor_votes??'--');
  card.appendChild(detail);
  const why=document.createElement('div');why.className='market-line';why.textContent=v.reason||'';card.appendChild(why);
  if(Array.isArray(v.ai_opinions)&&v.ai_opinions.length){
   const ai=document.createElement('div');ai.className='market-line';
   ai.textContent='AI: '+v.ai_opinions.map(a=>a.provider+': '+a.status+'/'+a.direction).join(' • ');
   card.appendChild(ai);
  }
  root.appendChild(card);
 });
}
function updatePairList(symbols){
 const sel=document.getElementById('pair'),old=sel.value;
 const signature=symbols.join('|');
 if(sel.dataset.signature===signature)return;
 sel.dataset.signature=signature;sel.innerHTML='';
 const all=document.createElement('option');all.value='';all.textContent='All available markets';sel.appendChild(all);
 symbols.forEach(s=>{
  const o=document.createElement('option');o.value=s;o.textContent=friendly(s)+' ('+s+')';sel.appendChild(o);
 });
 if(symbols.includes(old))sel.value=old;
}
function draw(d){
 currentState=d;
 const conn=document.getElementById('conn');conn.textContent=d.connection||'UNKNOWN';
 conn.className='stat-value '+(d.connection==='CONNECTED'?'feed-good':d.connection==='ERROR'?'feed-bad':'feed-wait');
 document.getElementById('venue').textContent=d.venue||'-';
 document.getElementById('candles').textContent=d.candles??0;
 document.getElementById('ticks').textContent=d.ticks??0;
 updatePairList(d.catalogue||[]);
 const err=document.getElementById('error');
 if(d.feed_error){err.style.display='block';err.textContent='Feed error: '+d.feed_error;}
 else{err.style.display='none';err.textContent='';}
 renderCards(d.markets||{});
 const selected=document.getElementById('pair').value;
 const candidates=d.markets||{};
 let symbol=selected;
 if(!symbol){
  symbol=Object.keys(candidates).find(k=>['UP','DOWN','CALL','PUT'].includes(String(candidates[k]?.signal||'').toUpperCase()))||'';
 }
 if(symbol&&candidates[symbol])setSignal(candidates[symbol],symbol);
 else setSignal(null,symbol);
 document.getElementById('actionStatus').textContent=d.busy?'Analyzing market...':d.last_scan?'Last analysis: '+new Date(d.last_scan*1000).toLocaleTimeString():'Choose a pair and press START.';
}
async function refresh(){
 try{const r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);draw(await r.json());}
 catch(e){const c=document.getElementById('conn');c.textContent='ERROR';c.className='stat-value feed-bad';}
}
async function generate(){
 const b=document.getElementById('go');if(b.disabled)return;
 b.disabled=true;b.textContent='ANALYZING...';
 document.getElementById('actionStatus').textContent='Scanning completed M1 candles...';
 try{
  const symbol=document.getElementById('pair').value||null;
  const r=await fetch('/api/generate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({symbol}),cache:'no-store'});
  const data=await r.json();
  if(!r.ok||!data.success)throw Error(data.error||'Analysis failed');
  await refresh();
  const chosen=symbol||(Object.keys(data.results||{})[0]||'');
  if(chosen&&data.results?.[chosen])setSignal(data.results[chosen],chosen);
  document.getElementById('actionStatus').textContent='Analysis complete.';
 }catch(e){
  const err=document.getElementById('error');err.style.display='block';err.textContent=e.message;
  document.getElementById('actionStatus').textContent='Analysis could not complete.';
 }finally{b.disabled=false;b.textContent='⭐ START / GENERATE SIGNAL';}
}
document.getElementById('pair').addEventListener('change',()=>{
 const s=document.getElementById('pair').value;
 if(s&&currentState?.markets?.[s])setSignal(currentState.markets[s],s);
 else setSignal(null,s);
});
refresh();setInterval(refresh,4000);
</script>
</body>
</html>"""


if __name__ == "__main__":
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    threading.Thread(target=initialize, daemon=True, name="FeedInit").start()
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False, threaded=True)