#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - NEON M1 DASHBOARD
Signal-only dashboard. No auto trading. No guaranteed results.
Uses the existing candle_store.py, scan.py and telegram_bot.py interfaces.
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
from scan import scan_all
from telegram_bot import telegram_ready, send_signal, send_test

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 30


def pct(value):
    try:
        value = float(value or 0)
        if value <= 1:
            value *= 100
        return round(max(0, min(100, value)), 1)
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
        self.history = deque(maxlen=100)
        self.locked_signals = {}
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
                old = self.feed
                self.feed = candidate
                self.assets = assets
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
                                self.feed = None
                                self.assets = []
                        try:
                            feed.close()
                        except Exception:
                            pass
                except Exception as exc:
                    self.error = "FEED STATUS: " + repr(exc)
            time.sleep(FEED_RETRY)

    def make_locked_item(self, row):
        pair = str(row.get("asset") or row.get("symbol") or "")
        action = str(row.get("action") or "NEUTRAL").upper()
        if not pair:
            return None
        enough = bool(row.get("enough"))
        entry_at = row.get("entry_at")
        candle_count = int(row.get("candles") or 0)
        candle_key = int(entry_at) if entry_at is not None else "WAIT-" + str(candle_count)
        if not enough or action not in ("CALL", "PUT"):
            direction, action = "WAIT", "NEUTRAL"
        else:
            direction = "UP" if action == "CALL" else "DOWN"
        votes = row.get("engine_votes") or row.get("votes") or {}
        return {
            "_candle_key": candle_key,
            "pair": pair,
            "direction": direction,
            "signal": action,
            "confidence": pct(row.get("confidence")),
            "type": "16-FAMILY HYBRID",
            "entry_at": entry_at,
            "entry_in": row.get("entry_in"),
            "candles": candle_count,
            "note": str(row.get("note") or ""),
            "engine_votes": votes,
            "time": time.time(),
            "preview": False,
        }

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return
        self.busy = True
        try:
            report = scan_all(
                self.store, periods=[PERIOD], engine="hybrid",
                top=200, include_neutral=True,
            )
            if not isinstance(report, dict):
                report = {"signals": [], "error": "Invalid scanner response"}
            rows = report.get("signals", [])
            if not isinstance(rows, list):
                rows = []
            new_history = []
            with self.lock:
                self.report = report
                self.last_scan = time.time()
                self.scan_count += 1
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    item = self.make_locked_item(row)
                    if not item:
                        continue
                    pair = item["pair"]
                    old = self.locked_signals.get(pair)
                    if old and old.get("_candle_key") == item["_candle_key"]:
                        continue
                    self.locked_signals[pair] = item
                    if item["direction"] in ("UP", "DOWN"):
                        new_history.append(dict(item))
                        alert_key = (pair, item["_candle_key"], item["signal"])
                        if alert_key not in self.sent_alerts:
                            self.sent_alerts.add(alert_key)
                            try:
                                send_signal(row)
                            except Exception as exc:
                                print("TELEGRAM ERROR:", repr(exc), flush=True)
                for item in new_history:
                    self.history.appendleft(item)
                if len(self.sent_alerts) > 5000:
                    self.sent_alerts = set(list(self.sent_alerts)[-2500:])
                if report.get("error"):
                    self.error = str(report["error"])
                elif report.get("errors"):
                    self.error = "\n".join(map(str, report["errors"][:4]))
                elif report.get("scanned"):
                    self.error = ""
            print(
                "STABLE SCAN:", "SCANNED", report.get("scanned", 0),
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
        self.request_scan.set()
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
            locked = [dict(x) for x in self.locked_signals.values()]
            running, busy, error = self.running, self.busy, self.error
            scan_count = self.scan_count
        status = {}
        if feed:
            try:
                status = feed.status() or {}
            except Exception:
                pass
        confirmed = [
            x for x in locked
            if x.get("direction") in ("UP", "DOWN")
            and (selected == "ALL" or x.get("pair") == selected)
        ]
        confirmed.sort(key=lambda x: x.get("confidence", 0), reverse=True)
        if confirmed:
            message = "M1 SIGNAL LOCKED — held until next candle"
        elif busy:
            message = "ANALYZING CLOSED M1 CANDLES..."
        else:
            message = "WAIT — NO CONFIRMED HYBRID SIGNAL"
        try:
            tg_ready = bool(telegram_ready())
        except Exception:
            tg_ready = False
        return {
            "running": running, "busy": busy,
            "connection": "CONNECTED" if status.get("connected") else "ERROR" if error else "STARTING",
            "timeframe": "M1", "engine": "16-FAMILY HYBRID",
            "pairs": assets, "pair_count": len(assets),
            "candles": self.store.total, "ticks": self.store.tick_total,
            "scanned": report.get("scanned", 0), "ready": report.get("ready", 0),
            "waiting": report.get("waiting", 0),
            "call_count": report.get("call_count", 0),
            "put_count": report.get("put_count", 0),
            "signals": confirmed, "history": history,
            "message": message, "scan_count": scan_count,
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
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#070b16">
<title>QX QUANT • AI SIGNAL CENTER</title>
<style>
:root{--bg:#070b16;--panel:#101a2c;--line:#243550;--muted:#8da2bf;--cyan:#42d9f5;--green:#16e6a0;--red:#ff527d;--gold:#ffc96b}
*{box-sizing:border-box}
body{margin:0;background:radial-gradient(ellipse at 50% -15%,#17334e 0,#070b16 48%);color:#f3f7ff;font-family:Inter,system-ui,Arial,sans-serif;padding:14px}
main{max-width:980px;margin:auto}
header{text-align:center;padding:15px 4px 19px}
.brand{font-size:11px;letter-spacing:4px;color:var(--cyan);font-weight:900}
h1{font-size:clamp(27px,7vw,43px);letter-spacing:1px;margin:8px 0 4px}
.sub{font-size:10px;color:var(--muted);letter-spacing:2px}
.pill{display:inline-flex;align-items:center;gap:8px;border:1px solid var(--line);border-radius:30px;padding:8px 13px;margin-top:13px;font-size:11px;color:var(--gold)}
.dot{width:7px;height:7px;border-radius:50%;background:var(--gold);display:inline-block}
.dot.on{background:var(--green);box-shadow:0 0 12px var(--green)}
.grid{display:grid;grid-template-columns:1fr;gap:12px}
.panel{background:linear-gradient(145deg,rgba(19,32,52,.97),rgba(11,20,35,.98));border:1px solid var(--line);border-radius:18px;padding:15px;box-shadow:0 12px 35px #0003}
.heading{font-size:11px;font-weight:900;letter-spacing:1.5px;color:#b8c9df;margin-bottom:13px}
.controls{display:grid;grid-template-columns:1fr 1fr;gap:9px}
select,button{width:100%;min-height:48px;border-radius:12px;border:1px solid #304967;background:#152740;color:white;padding:11px;font-size:13px}
select{grid-column:1/-1}
button{border:0;background:linear-gradient(105deg,#087da7,#4656d7);font-weight:900;letter-spacing:.4px}
button.alt{background:#1b2b43;border:1px solid #3a526e}
button:disabled{opacity:.55}
.signal{min-height:250px;border-radius:19px;border:1px solid #3a4a62;background:linear-gradient(145deg,#152238,#111a2b);display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;position:relative;overflow:hidden;padding:16px}
.signal.up{border:1px solid #16e6a0;background:radial-gradient(circle at 50% 20%,#12644e,#102b30 75%);box-shadow:inset 0 0 30px #16e6a022}
.signal.down{border:1px solid #ff527d;background:radial-gradient(circle at 50% 20%,#6b2440,#2b182d 75%);box-shadow:inset 0 0 30px #ff527d22}
.signal.wait{border-color:#46556c}
.signal .eyebrow{font-size:10px;letter-spacing:3px;color:#d1d9e7}
.direction{font-size:clamp(72px,20vw,116px);font-weight:1000;line-height:1;margin:5px 0;text-shadow:0 4px 30px #0005}
.up .direction{color:#8affd2}.down .direction{color:#ffabc1}
.callput{font-size:17px;letter-spacing:4px;font-weight:900}
.pairname{font-size:12px;margin-top:12px;color:#fff}
.smallnote{font-size:10px;color:#c0cde0;margin-top:8px}
.ringrow{display:flex;align-items:center;justify-content:center;gap:16px;margin:12px 0}
.ring{--score:0;width:76px;height:76px;border-radius:50%;background:conic-gradient(var(--cyan) calc(var(--score)*1%),#293a50 0);display:grid;place-items:center;position:relative}
.ring:before{content:"";position:absolute;inset:6px;background:#111d30;border-radius:50%}
.ring b{position:relative;font-size:17px}
.ringlabel{font-size:9px;color:var(--muted);letter-spacing:1px}
.statgrid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:10px}
.stat{padding:12px;background:#0b1526;border:1px solid #223650;border-radius:12px;min-width:0}
.stat span{display:block;color:var(--muted);font-size:9px;letter-spacing:1px}
.stat b{display:block;font-size:21px;margin-top:5px;overflow-wrap:anywhere}
.green{color:var(--green)}.red{color:var(--red)}.cyan{color:var(--cyan)}
.chartbox{height:210px;position:relative}
canvas{width:100%;height:100%;display:block}
.chartempty{position:absolute;inset:0;display:grid;place-items:center;color:var(--muted);font-size:11px;pointer-events:none}
.tablewrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;min-width:390px;font-size:11px}
td,th{text-align:left;padding:11px 7px;border-bottom:1px solid #22344d}
th{color:var(--muted);font-size:9px;letter-spacing:1px}
.tag{display:inline-block;padding:4px 7px;border-radius:20px;background:#1a3046;font-size:9px}
.muted{font-size:10px;line-height:1.6;color:var(--muted)}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:130px;overflow:auto;font-size:10px;color:#ffb6c4;background:#0a1220;padding:10px;border-radius:10px}
footer{text-align:center;color:#6f829c;font-size:9px;letter-spacing:1px;padding:20px 5px}
@media(min-width:720px){body{padding:22px}.grid.two{grid-template-columns:1.05fr .95fr}.statgrid{grid-template-columns:repeat(4,1fr)}}
</style>
</head>
<body><main>
<header>
 <div class="brand">QX QUANT • INTELLIGENCE SYSTEM</div>
 <h1>AI SIGNAL CENTER</h1>
 <div class="sub">LIVE OTC MARKET · 16-FAMILY HYBRID · M1</div>
 <div class="pill"><i class="dot" id="dot"></i><span id="connection">CONNECTING TO MARKET</span></div>
</header>

<div class="grid two">
 <section class="panel">
  <div class="heading">01 / MARKET CONTROL</div>
  <div class="controls">
   <select id="pair"><option value="ALL">ALL OTC PAIRS</option></select>
   <button id="generate" onclick="scanNow()">⚡ GENERATE SIGNAL</button>
   <button class="alt" id="toggle" onclick="toggleRun()">PAUSE SCAN</button>
  </div>
  <p class="muted" id="message">Connecting to the live OTC feed...</p>
  <div class="statgrid">
   <div class="stat"><span>OTC ASSETS</span><b id="pairs">0</b></div>
   <div class="stat"><span>SCANNED</span><b id="scanned">0</b></div>
   <div class="stat"><span>READY</span><b id="ready">0</b></div>
   <div class="stat"><span>SCAN CYCLES</span><b id="cycles">0</b></div>
  </div>
 </section>
 <section class="panel">
  <div class="heading">02 / SIGNAL OUTPUT</div>
  <div class="signal wait" id="result">
   <div class="eyebrow">CURRENT MARKET DECISION</div>
   <div class="direction" id="direction">WAIT</div>
   <div class="callput" id="callput">NO CONFIRMED SETUP</div>
   <div class="pairname" id="signalpair">Select a pair or wait for the scanner</div>
   <div class="smallnote" id="signalnote">Only completed M1 candles are analyzed</div>
  </div>
  <div class="ringrow">
   <div class="ring" id="ring" style="--score:0"><b id="score">--</b></div>
   <div><div class="ringlabel">ENGINE SCORE</div><div class="muted">Heuristic agreement score, not win probability.</div><div class="muted" id="entry">Entry timer: --</div></div>
  </div>
 </section>
</div>

<section class="panel">
 <div class="heading">03 / LIVE CANDLE CHART <span class="tag" id="chartpair">NO PAIR</span></div>
 <div class="chartbox"><canvas id="chart"></canvas><div class="chartempty" id="chartempty">Choose one OTC pair to load candles</div></div>
 <p class="muted">Chart is for visual context. Signal engine uses closed M1 candles.</p>
</section>

<section class="panel">
 <div class="heading">04 / SYSTEM PERFORMANCE SNAPSHOT</div>
 <div class="statgrid">
  <div class="stat"><span>SAVED CANDLES</span><b id="candles">0</b></div>
  <div class="stat"><span>LIVE TICKS</span><b id="ticks">0</b></div>
  <div class="stat"><span>UP SETUPS</span><b class="green" id="up">0</b></div>
  <div class="stat"><span>DOWN SETUPS</span><b class="red" id="down">0</b></div>
 </div>
</section>

<section class="panel">
 <div class="heading">05 / CONFIRMED SIGNALS</div>
 <div class="tablewrap"><table><thead><tr><th>ASSET</th><th>DIRECTION</th><th>ENGINE SCORE</th><th>STATUS</th></tr></thead><tbody id="signals"><tr><td colspan="4">Waiting for scanner...</td></tr></tbody></table></div>
</section>

<section class="panel">
 <div class="heading">06 / SIGNAL HISTORY</div>
 <div class="tablewrap"><table><thead><tr><th>TIME</th><th>ASSET</th><th>DIRECTION</th><th>ENGINE</th></tr></thead><tbody id="history"><tr><td colspan="4">No signal history yet</td></tr></tbody></table></div>
</section>

<section class="panel">
 <div class="heading">07 / SYSTEM DIAGNOSTICS</div>
 <div class="muted" id="telegram">Telegram alerts: checking...</div>
 <pre id="error">No errors reported.</pre>
 <p class="muted">Signal-only analysis. No automatic trading. No guaranteed profit. OTC price behavior can be noisy; WAIT is a valid result when the scanner finds no sufficiently strong agreement. Test results on a demo account before relying on any signal.</p>
</section>
<footer>QX QUANT · ANALYSIS ONLY · NO AUTO TRADING · NOT FINANCIAL ADVICE</footer>
</main>
<script>
const $=id=>document.getElementById(id);
let lastRunning=true, oldPairs="", chartTimer=null, lastChartPair="";
async function post(url){
 const r=await fetch(url,{method:"POST",cache:"no-store"});
 const d=await r.json().catch(()=>({}));
 if(!r.ok)throw Error(d.error||"HTTP "+r.status);
 return d;
}
async function scanNow(){
 const b=$("generate"); b.disabled=true; b.textContent="ANALYZING...";
 try{
  await post("/api/generate");
  $("message").textContent="Scan requested. Waiting for analysis of closed M1 candles...";
  await load(); setTimeout(load,900); setTimeout(load,2200);
 }catch(e){$("message").textContent=String(e);}
 finally{setTimeout(()=>{b.disabled=false;b.textContent="⚡ GENERATE SIGNAL";},1400);}
}
async function toggleRun(){
 try{await post(lastRunning?"/api/stop":"/api/start");await load();}
 catch(e){$("error").textContent=String(e);}
}
function waitSignal(msg){
 const box=$("result");box.className="signal wait";
 $("direction").textContent="WAIT";$("callput").textContent="NO CONFIRMED SETUP";
 $("signalpair").textContent=msg||"No confirmed signal for this selection";
 $("signalnote").textContent="No forced UP/DOWN prediction";
 $("score").textContent="--";$("ring").style.setProperty("--score",0);
 $("entry").textContent="Entry timer: --";
}
function render(d){
 const connected=d.connection==="CONNECTED";
 $("connection").textContent=(d.connection||"UNKNOWN")+" · M1";
 $("dot").className="dot"+(connected?" on":"");
 lastRunning=!!d.running;$("toggle").textContent=lastRunning?"PAUSE SCAN":"RESUME SCAN";
 const vals={pairs:d.pair_count,candles:d.candles,ticks:d.ticks,scanned:d.scanned,ready:d.ready,up:d.call_count,down:d.put_count,cycles:d.scan_count};
 Object.keys(vals).forEach(k=>$(k).textContent=vals[k]??0);
 $("message").textContent=d.message||"Waiting";
 $("telegram").textContent="Telegram alerts: "+(d.telegram_ready?"CONFIGURED":"NOT CONFIGURED");
 $("error").textContent=d.error||"No errors reported.";
 const pairs=d.pairs||[],key=pairs.join("|");
 if(key!==oldPairs){
  const s=$("pair"),prev=s.value;s.replaceChildren(new Option("ALL OTC PAIRS","ALL"));
  pairs.forEach(p=>s.add(new Option(p,p)));
  if([...s.options].some(o=>o.value===prev))s.value=prev;
  oldPairs=key;
 }
 const selected=$("pair").value;
 const rows=d.signals||[];
 const best=rows[0];
 if(best){
  const up=best.direction==="UP",box=$("result");
  box.className="signal "+(up?"up":"down");
  $("direction").textContent=best.direction;$("callput").textContent=up?"CALL / UP":"PUT / DOWN";
  $("signalpair").textContent=best.pair;
  $("signalnote").textContent="LOCKED FOR CURRENT M1 ENTRY CANDLE";
  const score=Math.round(best.confidence||0);
  $("score").textContent=score+"%";$("ring").style.setProperty("--score",score);
  $("entry").textContent="Entry timer: "+(best.entry_in==null?"--":best.entry_in+" sec");
 }else{waitSignal(d.message);}
 const body=$("signals");body.replaceChildren();
 if(!rows.length){const tr=body.insertRow(),td=tr.insertCell();td.colSpan=4;td.textContent="No confirmed direction — WAIT";}
 else rows.forEach(s=>{
  const tr=body.insertRow();
  [s.pair,s.direction,(s.confidence??0)+"%",s.type||"HYBRID"].forEach((v,i)=>{
   const td=tr.insertCell();td.textContent=v;
   if(i===1)td.className=s.direction==="UP"?"green":"red";
  });
 });
 const hist=$("history");hist.replaceChildren();
 if(!(d.history||[]).length){const tr=hist.insertRow(),td=tr.insertCell();td.colSpan=4;td.textContent="No signal history yet";}
 else d.history.slice(0,25).forEach(x=>{
  const tr=hist.insertRow(),t=x.time?new Date(x.time*1000).toLocaleTimeString():"--";
  [t,x.pair,x.direction,x.type||"HYBRID"].forEach((v,i)=>{
   const td=tr.insertCell();td.textContent=v;
   if(i===2)td.className=x.direction==="UP"?"green":"red";
  });
 });
 const chartPair=selected==="ALL"?(best?best.pair:""):selected;
 if(chartPair && chartPair!==lastChartPair){lastChartPair=chartPair;loadChart(chartPair);}
}
async function load(){
 try{
  const pair=$("pair").value;
  const r=await fetch("/api/state?pair="+encodeURIComponent(pair),{cache:"no-store"});
  if(!r.ok)throw Error("API HTTP "+r.status);
  render(await r.json());
 }catch(e){$("connection").textContent="CONNECTION ERROR";$("error").textContent=String(e);}
}
async function loadChart(pair){
 $("chartpair").textContent=pair||"NO PAIR";
 if(!pair||pair==="ALL")return;
 try{
  const r=await fetch("/api/candles?pair="+encodeURIComponent(pair)+"&limit=70",{cache:"no-store"});
  const d=await r.json();drawChart(d.candles||[]);
 }catch(e){drawChart([]);}
}
function drawChart(rows){
 const canvas=$("chart"),ctx=canvas.getContext("2d"),rect=canvas.getBoundingClientRect();
 const w=Math.max(280,rect.width),h=Math.max(150,rect.height),ratio=window.devicePixelRatio||1;
 canvas.width=Math.floor(w*ratio);canvas.height=Math.floor(h*ratio);ctx.setTransform(ratio,0,0,ratio,0,0);
 ctx.clearRect(0,0,w,h);
 if(!rows.length){$("chartempty").style.display="grid";return;}
 $("chartempty").style.display="none";
 const data=rows.filter(x=>Array.isArray(x)&&x.length>=5).slice(-65);
 if(!data.length){$("chartempty").style.display="grid";return;}
 const hi=Math.max(...data.map(x=>Number(x[3]))),lo=Math.min(...data.map(x=>Number(x[4])));
 const span=(hi-lo)||1,top=12,bottom=h-20,left=8,right=w-8;
 ctx.strokeStyle="#20334c";ctx.lineWidth=1;
 for(let i=0;i<4;i++){const y=top+(bottom-top)*i/3;ctx.beginPath();ctx.moveTo(left,y);ctx.lineTo(right,y);ctx.stroke();}
 const step=(right-left)/data.length,cw=Math.max(2,step*.56);
 data.forEach((c,i)=>{
  const x=left+i*step+step/2;
  const y=v=>bottom-(Number(v)-lo)/span*(bottom-top);
  const o=y(c[1]),cl=y(c[2]),hh=y(c[3]),ll=y(c[4]),up=Number(c[2])>=Number(c[1]);
  ctx.strokeStyle=up?"#16e6a0":"#ff527d";ctx.fillStyle=ctx.strokeStyle;ctx.lineWidth=1;
  ctx.beginPath();ctx.moveTo(x,hh);ctx.lineTo(x,ll);ctx.stroke();
  const bh=Math.max(2,Math.abs(cl-o));ctx.fillRect(x-cw/2,Math.min(o,cl),cw,bh);
 });
 ctx.fillStyle="#8da2bf";ctx.font="10px Arial";ctx.fillText(hi.toFixed(5),left,10);ctx.fillText(lo.toFixed(5),left,h-4);
}
$("pair").addEventListener("change",()=>{lastChartPair="";load();const p=$("pair").value;if(p!=="ALL"){lastChartPair=p;loadChart(p);}else{$("chartempty").style.display="grid";$("chartpair").textContent="ALL PAIRS";}});
window.addEventListener("resize",()=>{const p=$("pair").value;if(p!=="ALL")loadChart(p);});
load();setInterval(load,2000);
</script>
</body></html>"""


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
            return self.send_data({"ok": True, "engine": "16-family-hybrid-m1", "timeframe": "M1"})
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
            return self.send_data({"ok": True, "message": "M1 scan requested"})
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
    threading.Thread(target=bot.scan_loop, daemon=True, name="scanner").start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("QX QUANT NEON M1 DASHBOARD STARTED:", PORT, flush=True)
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