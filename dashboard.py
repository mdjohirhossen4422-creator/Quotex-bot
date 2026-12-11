#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX 100 AI ULTRA — mobile-first signal-only dashboard.
Works with candle_store.py, scan.py (scan_all), telegram_bot.py.
No auto-trading. No guaranteed win rate or profit.
"""
from __future__ import annotations

import os
import json
import time
import threading
import traceback
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from candle_store import CandleStore, MultiFeed
from scan import scan_all, SENSOR_COUNT, FAMILIES
from telegram_bot import telegram_ready, send_signal, send_test

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 30


def percent(value):
    try:
        n = float(value or 0)
        if n <= 1:
            n *= 100
        return round(max(0, min(100, n)), 1)
    except (TypeError, ValueError):
        return 0.0


class Bot:
    def __init__(self):
        self.store = CandleStore(os.environ.get("CANDLE_DB", "data/candles.db"))
        self.feed = None
        self.assets = []
        self.running = True
        self.busy = False
        self.error = ""
        self.report = {}
        self.history = deque(maxlen=150)
        self.locked = {}
        self.sent_alerts = set()
        self.last_scan = 0
        self.scan_count = 0
        self.lock = threading.RLock()
        self.feed_lock = threading.Lock()
        self.scan_lock = threading.Lock()
        self.request_scan = threading.Event()

    def connect(self):
        if not self.feed_lock.acquire(blocking=False):
            return
        candidate = None
        try:
            print("CONNECTING TO MARKET QX...", flush=True)
            candidate = MultiFeed(
                assets=None, periods=[PERIOD], store=self.store,
                wait_instruments=75, verbose=True,
            )
            status = candidate.status() or {}
            assets = list(candidate.assets or [])
            if not status.get("connected") or not assets:
                raise RuntimeError("Market feed not ready: " + str(status))
            with self.lock:
                old, self.feed, self.assets = self.feed, candidate, assets
                self.error = ""
                candidate = None
            if old:
                try:
                    old.close()
                except Exception:
                    pass
            print("MARKET CONNECTED:", len(assets), flush=True)
        except Exception:
            self.error = traceback.format_exc()
            print("FEED ERROR:", self.error, flush=True)
        finally:
            if candidate:
                try:
                    candidate.close()
                except Exception:
                    pass
            self.feed_lock.release()

    def feed_loop(self):
        while True:
            with self.lock:
                feed = self.feed
            if feed is None:
                self.connect()
            else:
                try:
                    if not (feed.status() or {}).get("connected"):
                        with self.lock:
                            if self.feed is feed:
                                self.feed, self.assets = None, []
                        try:
                            feed.close()
                        except Exception:
                            pass
                except Exception as exc:
                    self.error = "FEED STATUS: " + repr(exc)
            time.sleep(FEED_RETRY)

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return
        self.busy = True
        try:
            report = scan_all(
                self.store, periods=[PERIOD], engine="adaptive",
                top=300, include_neutral=True,
            )
            if not isinstance(report, dict):
                report = {"signals": [], "error": "Invalid scanner response"}
            rows = report.get("signals", [])
            if not isinstance(rows, list):
                rows = []
            with self.lock:
                self.report = report
                self.last_scan = time.time()
                self.scan_count += 1
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    pair = str(row.get("asset") or row.get("symbol") or "")
                    if not pair:
                        continue
                    action = str(row.get("action") or "NEUTRAL").upper()
                    direction = str(row.get("direction") or row.get("signal") or "WAIT").upper()
                    if action not in ("CALL", "PUT") or direction not in ("UP", "DOWN"):
                        action, direction = "NEUTRAL", "WAIT"
                    entry_at = row.get("entry_at")
                    candle_key = entry_at if entry_at is not None else "WAIT"
                    item = {
                        "pair": pair,
                        "direction": direction,
                        "signal": action,
                        "confidence": percent(row.get("confidence")),
                        "agreement": percent(row.get("agreement")),
                        "ready_sensors": row.get("ready_engines", row.get("ready", 0)),
                        "total_sensors": row.get("total_engines", SENSOR_COUNT),
                        "candles": row.get("candles", 0),
                        "entry_at": entry_at,
                        "entry_close": row.get("entry_close"),
                        "type": "100-SENSOR ADAPTIVE",
                        "note": str(row.get("reason") or row.get("note") or ""),
                        "family_votes": row.get("engine_votes") or {},
                        "time": time.time(),
                        "_candle_key": candle_key,
                    }
                    previous = self.locked.get(pair)
                    self.locked[pair] = item
                    if direction in ("UP", "DOWN") and (
                        not previous or previous.get("_candle_key") != candle_key
                    ):
                        self.history.appendleft(dict(item))
                        alert_key = (pair, str(candle_key), action)
                        if alert_key not in self.sent_alerts:
                            self.sent_alerts.add(alert_key)
                            try:
                                send_signal(row)
                            except Exception as exc:
                                print("TELEGRAM ERROR:", repr(exc), flush=True)
                if len(self.sent_alerts) > 5000:
                    self.sent_alerts = set(list(self.sent_alerts)[-2500:])
                if report.get("error"):
                    self.error = str(report["error"])
                elif report.get("errors"):
                    self.error = "\n".join(map(str, report["errors"][:4]))
                elif report.get("scanned"):
                    self.error = ""
            print(
                "100 SENSOR SCAN:", "SCANNED", report.get("scanned", 0),
                "READY", report.get("ready", 0),
                "UP", report.get("call_count", 0),
                "DOWN", report.get("put_count", 0), flush=True,
            )
        except Exception:
            self.error = traceback.format_exc()
            print("SCAN ERROR:", self.error, flush=True)
        finally:
            self.busy = False
            self.scan_lock.release()

    def scan_loop(self):
        while True:
            self.request_scan.wait(SCAN_INTERVAL)
            self.request_scan.clear()
            if self.running:
                self.scan_once()

    def state(self, selected="ALL"):
        with self.lock:
            feed = self.feed
            assets = list(self.assets)
            report = dict(self.report)
            history = list(self.history)
            locked = [dict(v) for v in self.locked.values()]
            running, busy, error = self.running, self.busy, self.error
            scan_count, last_scan = self.scan_count, self.last_scan
        status = {}
        if feed:
            try:
                status = feed.status() or {}
            except Exception:
                pass
        selected = selected or "ALL"
        matching = [
            x for x in locked
            if selected == "ALL" or x.get("pair") == selected
        ]
        confirmed = [x for x in matching if x.get("direction") in ("UP", "DOWN")]
        confirmed.sort(key=lambda x: (x.get("confidence", 0), x.get("agreement", 0)), reverse=True)
        if confirmed:
            message = f"{len(confirmed)} confirmed setup(s) — current M1 candle"
        elif busy:
            message = "ANALYZING CLOSED M1 CANDLES..."
        elif not report.get("scanned"):
            message = "WAIT — COLLECTING MARKET CANDLES"
        else:
            message = "WAIT — NO CONFIRMED SETUP FOR THIS SELECTION"
        try:
            tg_ready = bool(telegram_ready())
        except Exception:
            tg_ready = False
        return {
            "running": running, "busy": busy,
            "connection": "CONNECTED" if status.get("connected") else "ERROR" if error else "STARTING",
            "timeframe": "M1", "engine": "100-SENSOR ADAPTIVE HYBRID",
            "sensor_count": SENSOR_COUNT, "families": list(FAMILIES),
            "pairs": assets, "pair_count": len(assets),
            "candles": getattr(self.store, "total", 0),
            "ticks": getattr(self.store, "tick_total", 0),
            "scanned": report.get("scanned", 0), "ready": report.get("ready", 0),
            "waiting": report.get("waiting", 0),
            "call_count": report.get("call_count", 0),
            "put_count": report.get("put_count", 0),
            "signals": confirmed, "all_signals": matching,
            "history": [x for x in history if selected == "ALL" or x.get("pair") == selected],
            "message": message, "scan_count": scan_count, "last_scan": last_scan,
            "signal_lock": True, "telegram_ready": tg_ready,
            "error": error[-1800:],
        }

    def candles(self, pair, limit=100):
        with self.lock:
            feed = self.feed
        if feed:
            try:
                return feed.get_candles(pair, PERIOD, limit)
            except Exception:
                pass
        return self.store.get_candles(pair, PERIOD, limit)


bot = Bot()

HTML = r"""<!doctype html>
<html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#070b16"><title>QUOTEX 100 AI ULTRA</title>
<style>
:root{--bg:#070b16;--panel:#101b2d;--line:#263a56;--muted:#91a6c1;--cyan:#43dcf5;--green:#19e6a3;--red:#ff557f;--gold:#ffd078}
*{box-sizing:border-box}body{margin:0;padding:13px;background:radial-gradient(ellipse at 50% -15%,#1a3a56 0,#070b16 52%);color:#f4f8ff;font-family:system-ui,Arial,sans-serif}
main{max-width:1000px;margin:auto}header{text-align:center;padding:16px 4px 20px}.brand{font-size:10px;letter-spacing:4px;color:var(--cyan);font-weight:900}
h1{font-size:clamp(28px,7vw,44px);margin:8px 0 3px;letter-spacing:1px}.sub{font-size:10px;letter-spacing:2px;color:var(--muted)}
.pill{display:inline-flex;gap:8px;align-items:center;border:1px solid var(--line);border-radius:30px;padding:8px 13px;margin-top:13px;font-size:11px;color:var(--gold)}
.dot{width:7px;height:7px;border-radius:50%;background:var(--gold)}.dot.on{background:var(--green);box-shadow:0 0 12px var(--green)}
.grid{display:grid;grid-template-columns:1fr;gap:12px}.panel{background:linear-gradient(145deg,#14233aee,#0c1729f5);border:1px solid var(--line);border-radius:18px;padding:15px;margin-bottom:12px;box-shadow:0 12px 35px #0003}
.heading{font-size:11px;font-weight:900;letter-spacing:1.4px;color:#c0d0e5;margin-bottom:13px}
.controls{display:grid;grid-template-columns:1fr 1fr;gap:9px}select,button{width:100%;min-height:48px;border-radius:12px;border:1px solid #355171;background:#152942;color:white;padding:11px;font-size:13px}
select{grid-column:1/-1}button{border:0;background:linear-gradient(105deg,#087fa7,#4b55d6);font-weight:900}button.alt{background:#1b2c45;border:1px solid #3b5574}button:disabled{opacity:.55}
.signal{min-height:240px;border:1px solid #40516b;border-radius:18px;background:#111d30;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:15px}
.signal.up{border-color:var(--green);background:radial-gradient(circle at 50% 15%,#145c49,#102a30 76%)}.signal.down{border-color:var(--red);background:radial-gradient(circle at 50% 15%,#68243e,#2b182d 76%)}
.eyebrow{font-size:10px;letter-spacing:3px;color:#d4deed}.direction{font-size:clamp(70px,20vw,112px);font-weight:1000;line-height:1;margin:6px 0}.up .direction{color:#8dffd4}.down .direction{color:#ffadc4}
.callput{font-size:17px;letter-spacing:4px;font-weight:900}.pairname{font-size:13px;margin-top:12px}.note{font-size:10px;color:#c4d0e0;margin-top:8px;line-height:1.5}
.metrics{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:11px}.metric{padding:12px;background:#0a1526;border:1px solid #223650;border-radius:12px}.metric span{display:block;color:var(--muted);font-size:9px;letter-spacing:1px}.metric b{display:block;font-size:21px;margin-top:4px;overflow-wrap:anywhere}
.scoreline{display:flex;align-items:center;gap:13px;margin-top:12px}.ring{width:72px;height:72px;border-radius:50%;display:grid;place-items:center;background:conic-gradient(var(--cyan) calc(var(--score)*1%),#293a50 0);position:relative;flex:none}.ring:before{content:"";position:absolute;inset:6px;background:#111d30;border-radius:50%}.ring b{position:relative;font-size:16px}.muted{font-size:10px;line-height:1.6;color:var(--muted)}
.chartbox{height:205px;position:relative}canvas{width:100%;height:100%;display:block}.chartempty{position:absolute;inset:0;display:grid;place-items:center;color:var(--muted);font-size:11px;pointer-events:none}
.tablewrap{overflow-x:auto}table{width:100%;border-collapse:collapse;min-width:380px;font-size:11px}td,th{text-align:left;padding:10px 7px;border-bottom:1px solid #22344d}th{color:var(--muted);font-size:9px;letter-spacing:1px}.uptext{color:var(--green)}.downtext{color:var(--red)}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:130px;overflow:auto;font-size:10px;color:#ffb6c4;background:#0a1220;padding:10px;border-radius:10px}
footer{text-align:center;color:#70849f;font-size:9px;letter-spacing:1px;padding:17px 5px}
@media(min-width:720px){body{padding:22px}.grid.two{grid-template-columns:1fr 1fr}.metrics{grid-template-columns:repeat(4,1fr)}}
</style></head><body><main>
<header><div class="brand">QX QUANT • ADAPTIVE INTELLIGENCE</div><h1>100 AI ULTRA</h1><div class="sub">100 SENSOR HYBRID · LIVE OTC · M1</div>
<div class="pill"><i class="dot" id="dot"></i><span id="connection">CONNECTING TO MARKET</span></div></header>
<div class="grid two">
<section class="panel"><div class="heading">01 / MARKET CONTROL</div><div class="controls">
<select id="pair"><option value="ALL">ALL OTC PAIRS</option></select>
<button id="generate" onclick="generate()">⚡ GENERATE SIGNAL</button><button class="alt" id="toggle" onclick="toggleRun()">PAUSE SCAN</button></div>
<p class="muted" id="message">Connecting to live OTC feed...</p>
<div class="metrics"><div class="metric"><span>OTC ASSETS</span><b id="pairs">0</b></div><div class="metric"><span>SCANNED</span><b id="scanned">0</b></div><div class="metric"><span>READY</span><b id="ready">0</b></div><div class="metric"><span>SCAN CYCLES</span><b id="cycles">0</b></div></div></section>
<section class="panel"><div class="heading">02 / LIVE SIGNAL</div><div class="signal" id="signal">
<div class="eyebrow">CURRENT MARKET DECISION</div><div class="direction" id="direction">WAIT</div><div class="callput" id="callput">NO CONFIRMED SETUP</div>
<div class="pairname" id="signalpair">Choose an OTC pair</div><div class="note" id="signalnote">Closed M1 candle analysis only</div></div>
<div class="scoreline"><div class="ring" id="ring" style="--score:0"><b id="score">--</b></div><div><b>CONSENSUS SCORE</b><div class="muted">Agreement score, not a win probability.</div><div class="muted" id="agreement">Sensor agreement: --</div></div></div></section>
</div>
<section class="panel"><div class="heading">03 / M1 CANDLE CHART — <span id="chartpair">NO PAIR</span></div><div class="chartbox"><canvas id="chart"></canvas><div class="chartempty" id="chartempty">Select a pair to load candles</div></div><p class="muted">Chart is contextual only. Signals use completed candles.</p></section>
<section class="panel"><div class="heading">04 / ENGINE STATUS</div><div class="metrics">
<div class="metric"><span>SAVED CANDLES</span><b id="candles">0</b></div><div class="metric"><span>LIVE TICKS</span><b id="ticks">0</b></div><div class="metric"><span>UP SETUPS</span><b class="uptext" id="up">0</b></div><div class="metric"><span>DOWN SETUPS</span><b class="downtext" id="down">0</b></div></div><p class="muted" id="families">10 analysis families · 100 parameterized sensors</p></section>
<section class="panel"><div class="heading">05 / CONFIRMED SIGNALS</div><div class="tablewrap"><table><thead><tr><th>ASSET</th><th>DIRECTION</th><th>SCORE</th><th>AGREEMENT</th></tr></thead><tbody id="signals"><tr><td colspan="4">Waiting for scanner...</td></tr></tbody></table></div></section>
<section class="panel"><div class="heading">06 / SIGNAL HISTORY</div><div class="tablewrap"><table><thead><tr><th>TIME</th><th>ASSET</th><th>DIRECTION</th><th>SCORE</th></tr></thead><tbody id="history"><tr><td colspan="4">No signals yet</td></tr></tbody></table></div></section>
<section class="panel"><div class="heading">07 / SYSTEM DIAGNOSTICS</div><div class="muted" id="telegram">Telegram: checking...</div><pre id="error">No errors reported.</pre>
<p class="muted">Signal-only. No automatic trading. No guaranteed 80% accuracy or profit. The 100 sensors are parameterized technical tests, not 100 independent AI models. Verify performance on unseen data and demo trading before relying on signals.</p></section>
<footer>QX QUANT · ANALYSIS ONLY · NO AUTO TRADING · NOT FINANCIAL ADVICE</footer>
</main><script>
const $=id=>document.getElementById(id);let running=true,pairKey="",lastChart="";
async function post(url){const r=await fetch(url,{method:"POST",cache:"no-store"});const d=await r.json().catch(()=>({}));if(!r.ok)throw Error(d.error||"HTTP "+r.status);return d;}
async function generate(){const b=$("generate");b.disabled=true;b.textContent="ANALYZING...";try{await post("/api/generate");$("message").textContent="Scan requested — analyzing latest completed M1 candles.";await load();setTimeout(load,800);setTimeout(load,1800);}catch(e){$("message").textContent=String(e);}finally{setTimeout(()=>{b.disabled=false;b.textContent="⚡ GENERATE SIGNAL";},1300);}}
async function toggleRun(){try{await post(running?"/api/stop":"/api/start");await load();}catch(e){$("error").textContent=String(e);}}
function wait(msg){$("signal").className="signal";$("direction").textContent="WAIT";$("callput").textContent="NO CONFIRMED SETUP";$("signalpair").textContent=msg||"No strong setup for this pair";$("signalnote").textContent="No forced UP/DOWN prediction";$("score").textContent="--";$("ring").style.setProperty("--score",0);$("agreement").textContent="Sensor agreement: --";}
function tableEmpty(id,msg,cols){const b=$(id);b.replaceChildren();const tr=b.insertRow(),td=tr.insertCell();td.colSpan=cols;td.textContent=msg;}
function render(d){
 const connected=d.connection==="CONNECTED";$("connection").textContent=(d.connection||"UNKNOWN")+" · M1";$("dot").className="dot"+(connected?" on":"");
 running=!!d.running;$("toggle").textContent=running?"PAUSE SCAN":"RESUME SCAN";
 const vals={pairs:d.pair_count,candles:d.candles,ticks:d.ticks,scanned:d.scanned,ready:d.ready,up:d.call_count,down:d.put_count,cycles:d.scan_count};
 Object.entries(vals).forEach(([k,v])=>$(k).textContent=v??0);
 $("message").textContent=d.message||"Waiting";$("telegram").textContent="Telegram: "+(d.telegram_ready?"CONFIGURED":"NOT CONFIGURED");
 $("error").textContent=d.error||"No errors reported."; $("families").textContent=(d.sensor_count||100)+" parameterized sensors · "+(d.families||[]).length+" analysis families";
 const pairs=d.pairs||[],key=pairs.join("|");if(key!==pairKey){const sel=$("pair"),old=sel.value;sel.replaceChildren(new Option("ALL OTC PAIRS","ALL"));pairs.forEach(p=>sel.add(new Option(p,p)));if([...sel.options].some(o=>o.value===old))sel.value=old;pairKey=key;}
 const rows=d.signals||[],best=rows[0];
 if(best){const up=best.direction==="UP",score=Math.round(best.confidence||0);$("signal").className="signal "+(up?"up":"down");$("direction").textContent=best.direction;$("callput").textContent=up?"CALL / UP":"PUT / DOWN";$("signalpair").textContent=best.pair;$("signalnote").textContent=best.note||"Confirmed hybrid setup";$("score").textContent=score+"%";$("ring").style.setProperty("--score",score);$("agreement").textContent="Sensor agreement: "+(best.agreement??0)+"% · "+(best.ready_sensors??"--")+"/"+(best.total_sensors??100)+" active";}
 else wait(d.message);
 const body=$("signals");body.replaceChildren();if(!rows.length)tableEmpty("signals","No confirmed direction — WAIT",4);else rows.forEach(x=>{const tr=body.insertRow();[x.pair,x.direction,(x.confidence??0)+"%",(x.agreement??0)+"%"].forEach((v,i)=>{const td=tr.insertCell();td.textContent=v;if(i===1)td.className=x.direction==="UP"?"uptext":"downtext";});});
 const hist=$("history");hist.replaceChildren();if(!(d.history||[]).length)tableEmpty("history","No signals yet",4);else d.history.slice(0,30).forEach(x=>{const tr=hist.insertRow(),t=x.time?new Date(x.time*1000).toLocaleTimeString():"--";[t,x.pair,x.direction,(x.confidence??0)+"%"].forEach((v,i)=>{const td=tr.insertCell();td.textContent=v;if(i===2)td.className=x.direction==="UP"?"uptext":"downtext";});});
 const selected=$("pair").value,cp=selected==="ALL"?(best?best.pair:""):selected;if(cp&&cp!==lastChart){lastChart=cp;loadChart(cp);}
}
async function load(){try{const p=$("pair").value,r=await fetch("/api/state?pair="+encodeURIComponent(p),{cache:"no-store"});if(!r.ok)throw Error("API HTTP "+r.status);render(await r.json());}catch(e){$("connection").textContent="CONNECTION ERROR";$("error").textContent=String(e);}}
async function loadChart(pair){$("chartpair").textContent=pair||"NO PAIR";if(!pair||pair==="ALL")return;try{const r=await fetch("/api/candles?pair="+encodeURIComponent(pair)+"&limit=70",{cache:"no-store"});const d=await r.json();drawChart(d.candles||[]);}catch(e){drawChart([]);}}
function drawChart(rows){const c=$("chart"),ctx=c.getContext("2d"),rect=c.getBoundingClientRect(),w=Math.max(280,rect.width),h=Math.max(150,rect.height),ratio=devicePixelRatio||1;c.width=w*ratio;c.height=h*ratio;ctx.setTransform(ratio,0,0,ratio,0,0);ctx.clearRect(0,0,w,h);
 const data=rows.filter(x=>Array.isArray(x)&&x.length>=5).slice(-65);if(!data.length){$("chartempty").style.display="grid";return;}$("chartempty").style.display="none";
 const hi=Math.max(...data.map(x=>+x[3])),lo=Math.min(...data.map(x=>+x[4])),span=hi-lo||1,top=12,bottom=h-20,left=8,right=w-8;ctx.strokeStyle="#20334c";
 for(let i=0;i<4;i++){const y=top+(bottom-top)*i/3;ctx.beginPath();ctx.moveTo(left,y);ctx.lineTo(right,y);ctx.stroke();}
 const step=(right-left)/data.length,cw=Math.max(2,step*.56);data.forEach((v,i)=>{const x=left+i*step+step/2,y=n=>bottom-(+n-lo)/span*(bottom-top),o=y(v[1]),cl=y(v[2]),up=+v[2]>=+v[1];ctx.strokeStyle=ctx.fillStyle=up?"#19e6a3":"#ff557f";ctx.beginPath();ctx.moveTo(x,y(v[3]));ctx.lineTo(x,y(v[4]));ctx.stroke();ctx.fillRect(x-cw/2,Math.min(o,cl),cw,Math.max(2,Math.abs(cl-o)));});
 ctx.fillStyle="#91a6c1";ctx.font="10px Arial";ctx.fillText(hi.toFixed(5),left,10);ctx.fillText(lo.toFixed(5),left,h-4);}
$("pair").addEventListener("change",()=>{lastChart="";load();const p=$("pair").value;if(p!=="ALL"){lastChart=p;loadChart(p);}else{$("chartempty").style.display="grid";$("chartpair").textContent="ALL PAIRS";wait("Choose one OTC pair");}});
window.addEventListener("resize",()=>{if($("pair").value!=="ALL")loadChart($("pair").value);});load();setInterval(load,2000);
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def send_data(self, data, content_type="application/json; charset=utf-8", status=200):
        body = data.encode("utf-8") if isinstance(data, str) else json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            return self.send_data(HTML, "text/html; charset=utf-8")
        if parsed.path == "/health":
            return self.send_data({"ok": True, "engine": "100-sensor-adaptive-hybrid", "timeframe": "M1"})
        if parsed.path == "/api/state":
            selected = parse_qs(parsed.query).get("pair", ["ALL"])[0]
            return self.send_data(bot.state(selected))
        if parsed.path == "/api/candles":
            q = parse_qs(parsed.query)
            pair = q.get("pair", [""])[0]
            try:
                limit = max(10, min(200, int(q.get("limit", ["80"])[0])))
            except ValueError:
                limit = 80
            if not pair or pair == "ALL":
                return self.send_data({"candles": []})
            return self.send_data({"pair": pair, "period": PERIOD, "candles": bot.candles(pair, limit)})
        self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path
        if path in ("/api/start", "/api/generate"):
            bot.running = True
            bot.request_scan.set()
            return self.send_data({"ok": True, "message": "Adaptive M1 scan requested"})
        if path == "/api/stop":
            bot.running = False
            bot.request_scan.clear()
            return self.send_data({"ok": True, "running": False})
        if path == "/api/telegram-test":
            try:
                if not telegram_ready():
                    return self.send_data({"ok": False, "error": "Telegram not configured"}, status=400)
                return self.send_data({"ok": bool(send_test())})
            except Exception as exc:
                return self.send_data({"ok": False, "error": str(exc)}, status=500)
        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


def main():
    threading.Thread(target=bot.feed_loop, daemon=True, name="market-feed").start()
    threading.Thread(target=bot.scan_loop, daemon=True, name="adaptive-scanner").start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("QUOTEX 100 AI ULTRA DASHBOARD STARTED:", PORT, flush=True)
    try:
        server.serve_forever()
    finally:
        if bot.feed:
            try:
                bot.feed.close()
            except Exception:
                pass
        try:
            bot.store.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()