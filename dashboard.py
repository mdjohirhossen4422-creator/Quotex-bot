#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX AI SIGNAL DASHBOARD
Weighted hybrid scanner | OTC M1 | Signal-only | No auto trading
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
        n = float(value or 0)
        if 0 <= n <= 1:
            n *= 100
        return round(max(0, min(100, n)), 1)
    except (ValueError, TypeError):
        return 0.0


class Bot:
    def __init__(self):
        self.store = CandleStore(os.environ.get("CANDLE_DB", "data/candles.db"))
        self.feed = None
        self.assets = []
        self.running = True
        self.busy = False
        self.report = {}
        self.error = ""
        self.last_scan = 0
        self.scan_count = 0
        self.history = deque(maxlen=100)
        self.seen = set()
        self.lock = threading.RLock()
        self.feed_lock = threading.Lock()
        self.scan_lock = threading.Lock()
        self.request_scan = threading.Event()

    def connect(self):
        if not self.feed_lock.acquire(blocking=False):
            return
        candidate = None
        try:
            print("CONNECTING MARKET QX...", flush=True)
            candidate = MultiFeed(
                assets=None, periods=[PERIOD], store=self.store,
                wait_instruments=75, verbose=True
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
                    status = feed.status() or {}
                    if not status.get("connected"):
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

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return
        self.busy = True
        try:
            report = scan_all(
                self.store, periods=[PERIOD], engine="hybrid",
                top=200, include_neutral=True
            )
            if not isinstance(report, dict):
                raise TypeError("Invalid scanner result")
            now = time.time()
            fresh = []
            for row in report.get("signals", []):
                if not isinstance(row, dict):
                    continue
                action = str(row.get("action", "NEUTRAL")).upper()
                if action not in ("CALL", "PUT"):
                    continue
                pair = str(row.get("asset") or row.get("symbol") or "")
                entry = int(row.get("entry_at") or 0)
                key = (pair, action, entry)
                if key in self.seen:
                    continue
                self.seen.add(key)
                if len(self.seen) > 5000:
                    self.seen.clear()
                    self.seen.add(key)
                values = row.get("values") or {}
                item = {
                    "time": now, "pair": pair, "signal": action,
                    "direction": "UP" if action == "CALL" else "DOWN",
                    "confidence": pct(row.get("confidence")),
                    "agreement": pct(values.get("agreement")),
                }
                fresh.append(item)
                try:
                    send_signal(row)
                except Exception as exc:
                    print("TELEGRAM ERROR:", repr(exc), flush=True)
            with self.lock:
                self.report = report
                self.last_scan = now
                self.scan_count += 1
                self.history.extendleft(reversed(fresh))
                errors = report.get("errors") or []
                if report.get("error"):
                    self.error = str(report["error"])
                elif errors:
                    self.error = "\n".join(map(str, errors[:5]))
                elif report.get("scanned"):
                    self.error = ""
            print(
                "SCAN:", "PAIRS", report.get("scanned", 0),
                "READY", report.get("ready", 0),
                "UP", report.get("call_count", 0),
                "DOWN", report.get("put_count", 0), flush=True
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
            report = dict(self.report)
            assets = list(self.assets)
            history = list(self.history)
            feed = self.feed
            error = self.error
            running = self.running
            busy = self.busy
        feed_status = {}
        if feed:
            try:
                feed_status = feed.status() or {}
            except Exception:
                pass
        signals = []
        for row in report.get("signals", []):
            if not isinstance(row, dict):
                continue
            action = str(row.get("action", "NEUTRAL")).upper()
            if action not in ("CALL", "PUT"):
                continue
            pair = str(row.get("asset") or row.get("symbol") or "")
            if selected != "ALL" and pair != selected:
                continue
            values = row.get("values") or {}
            signals.append({
                "pair": pair, "signal": action,
                "direction": "UP" if action == "CALL" else "DOWN",
                "confidence": pct(row.get("confidence")),
                "agreement": pct(values.get("agreement")),
                "entry_in": row.get("entry_in"),
                "candles": row.get("candles", 0),
                "votes": values.get("engine_votes", {}),
            })
        signals.sort(key=lambda x: x["confidence"], reverse=True)
        return {
            "running": running, "busy": busy,
            "connection": "CONNECTED" if feed_status.get("connected") else "ERROR" if error else "STARTING",
            "timeframe": "M1", "pairs": assets, "pair_count": len(assets),
            "candles": self.store.total, "ticks": self.store.tick_total,
            "scanned": report.get("scanned", 0), "ready": report.get("ready", 0),
            "waiting": report.get("waiting", 0),
            "signal_count": report.get("signal_count", 0),
            "call_count": report.get("call_count", 0), "put_count": report.get("put_count", 0),
            "signals": signals, "history": history,
            "message": report.get("message", "WAITING FOR LIVE CANDLES"),
            "last_scan": self.last_scan, "scan_count": self.scan_count,
            "telegram_ready": telegram_ready(), "error": error[-2000:],
        }


bot = Bot()

HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#090817">
<title>QUOTEX AI SIGNAL</title>
<style>
:root{color-scheme:dark;--bg:#090817;--panel:#14122a;--panel2:#1b1836;--line:#302b55;--muted:#a7a2c7;--purple:#a78bfa;--cyan:#67e8f9;--green:#39f2b2;--red:#ff668a;--gold:#f8d477}
*{box-sizing:border-box}
body{margin:0;padding:14px;background:radial-gradient(ellipse at 50% -10%,#292052 0,#100e22 42%,var(--bg) 78%);color:#f8f7ff;font-family:Inter,Arial,sans-serif;min-height:100vh}
.wrap{max-width:980px;margin:auto}
header{text-align:center;padding:17px 8px 20px}
.logo{font-size:12px;letter-spacing:4px;color:var(--cyan);font-weight:800}
h1{font-size:clamp(25px,6vw,39px);margin:9px 0 5px;letter-spacing:1px}
.sub{font-size:11px;letter-spacing:1.5px;color:var(--muted)}
.statusline{display:inline-flex;gap:8px;align-items:center;margin-top:14px;padding:8px 13px;border:1px solid var(--line);border-radius:99px;background:#17142b;color:var(--gold);font-size:12px}
.dot{width:8px;height:8px;border-radius:50%;background:currentColor;box-shadow:0 0 12px currentColor}
.panel{background:linear-gradient(145deg,#191632,#111024);border:1px solid var(--line);border-radius:20px;padding:16px;margin:13px 0;box-shadow:0 12px 35px #0003}
.panel-title{font-size:12px;letter-spacing:1.4px;color:#d7d2f4;font-weight:800;margin:0 0 13px}
.controls{display:grid;grid-template-columns:1fr;gap:9px}
select,button{width:100%;min-height:48px;border-radius:13px;border:1px solid #49416f;background:#211d40;color:white;padding:12px 14px;font-size:15px}
button{border:0;background:linear-gradient(100deg,#8b5cf6,#5b8cff);font-weight:900;letter-spacing:.6px;cursor:pointer}
button.secondary{background:#272344;border:1px solid #49416f;color:#ddd8ff}
button:disabled{opacity:.55}
.actions{display:grid;grid-template-columns:1fr 1fr;gap:9px}
.signal{min-height:260px;border:2px solid #64552b;border-radius:22px;background:linear-gradient(145deg,#302713,#1b1826);display:flex;flex-direction:column;justify-content:center;align-items:center;text-align:center;padding:20px;transition:.2s}
.signal.up{background:linear-gradient(145deg,#064b3c,#102b30);border-color:#26e6ac;color:#78ffd1;box-shadow:0 0 28px #16dba533}
.signal.down{background:linear-gradient(145deg,#591a38,#29152e);border-color:#ff638e;color:#ff9bb5;box-shadow:0 0 28px #ff638e33}
.arrow{font-size:53px;line-height:1}.direction{font-size:clamp(72px,19vw,112px);font-weight:1000;line-height:1.05;letter-spacing:1px}
.callput{font-size:22px;font-weight:900;letter-spacing:3px;margin-top:4px}
.pairname{font-size:13px;margin-top:13px;color:#f1edff}
.hint{font-size:11px;color:var(--muted);margin-top:9px}
.stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin-top:12px}
.stat{background:#1c1935;border:1px solid #302b55;border-radius:14px;padding:13px}
.stat span{font-size:10px;color:var(--muted);letter-spacing:1px}
.stat b{display:block;font-size:23px;margin-top:6px;overflow-wrap:anywhere}
.green{color:var(--green)}.red{color:var(--red)}.gold{color:var(--gold)}.purple{color:var(--purple)}
.tablewrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;min-width:470px;font-size:12px}
th,td{text-align:left;padding:12px 8px;border-bottom:1px solid #302b55}
th{font-size:10px;letter-spacing:1px;color:var(--muted)}
.muted{color:var(--muted);font-size:11px;line-height:1.6}
pre{white-space:pre-wrap;overflow-wrap:anywhere;color:#d4cff2;font-size:11px;line-height:1.55;max-height:300px;overflow:auto}
.enginegrid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.engine{background:#1d1a38;border:1px solid #34305a;border-radius:12px;padding:10px}
.engine strong{display:block;font-size:11px;color:#dcd7fa}
.engine span{display:block;font-size:12px;margin-top:6px;color:var(--cyan)}
.foot{text-align:center;padding:14px 8px 25px;color:#8580a7;font-size:10px;line-height:1.6}
@media(min-width:650px){body{padding:22px}.controls{grid-template-columns:1.4fr 1fr}.stats{grid-template-columns:repeat(4,minmax(0,1fr))}.enginegrid{grid-template-columns:repeat(3,minmax(0,1fr))}.signal{min-height:290px}}
</style>
</head>
<body><main class="wrap">
<header>
<div class="logo">QX • QUANT SYSTEM</div>
<h1>QUOTEX AI SIGNAL</h1>
<div class="sub">WEIGHTED HYBRID ANALYSIS · LIVE OTC · M1</div>
<div id="connection" class="statusline"><i class="dot"></i><span>CONNECTING...</span></div>
</header>

<section class="panel">
<div class="panel-title">MARKET CONTROL</div>
<div class="controls">
<select id="pair"><option value="ALL">ALL OTC PAIRS</option></select>
<div class="actions">
<button id="generate" onclick="generateSignal()">⚡ SCAN NOW</button>
<button class="secondary" id="runToggle" onclick="toggleRun()">PAUSE SCAN</button>
</div>
</div>
<p id="message" class="muted">Waiting for market feed and completed candles...</p>
</section>

<section class="panel">
<div class="panel-title">TOP CONFIRMED SIGNAL</div>
<div id="result" class="signal">
<div class="arrow">⌛</div><div class="direction">WAIT</div>
<div class="callput">NO CONFIRMED SIGNAL</div>
<div class="pairname">Collecting live OTC candles</div>
<div class="hint">Signals appear only when core engines agree</div>
</div>
<div class="stats">
<div class="stat"><span>CONFIDENCE SCORE</span><b id="confidence" class="purple">--</b></div>
<div class="stat"><span>CORE AGREEMENT</span><b id="agreement">--</b></div>
<div class="stat"><span>ENTRY COUNTDOWN</span><b id="entry">--</b></div>
<div class="stat"><span>CANDLE HISTORY</span><b id="candle">--</b></div>
</div>
</section>

<section class="panel">
<div class="panel-title">LIVE SYSTEM METRICS</div>
<div class="stats">
<div class="stat"><span>OTC PAIRS</span><b id="pairs">0</b></div>
<div class="stat"><span>SAVED CANDLES</span><b id="candles">0</b></div>
<div class="stat"><span>LIVE TICKS</span><b id="ticks">0</b></div>
<div class="stat"><span>PAIRS SCANNED</span><b id="scanned">0</b></div>
<div class="stat"><span>UP SIGNALS</span><b id="up" class="green">0</b></div>
<div class="stat"><span>DOWN SIGNALS</span><b id="down" class="red">0</b></div>
<div class="stat"><span>READY PAIRS</span><b id="ready">0</b></div>
<div class="stat"><span>SCAN CYCLES</span><b id="cycles">0</b></div>
</div>
</section>

<section class="panel">
<div class="panel-title">AVAILABLE SIGNALS</div>
<div class="tablewrap"><table><thead><tr><th>PAIR</th><th>DIRECTION</th><th>SCORE</th><th>AGREEMENT</th></tr></thead><tbody id="signals"><tr><td colspan="4">Waiting...</td></tr></tbody></table></div>
</section>

<section class="panel">
<div class="panel-title">SIGNAL HISTORY</div>
<div class="tablewrap"><table><thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>SCORE</th></tr></thead><tbody id="history"><tr><td colspan="4">No signal history yet</td></tr></tbody></table></div>
</section>

<section class="panel">
<div class="panel-title">ENGINE CONSENSUS DETAILS</div>
<div id="engines" class="enginegrid"><div class="muted">Waiting for analysis...</div></div>
</section>

<section class="panel">
<div class="panel-title">SYSTEM DIAGNOSTICS</div>
<p id="telegram" class="muted">Telegram: checking...</p>
<pre id="error">No errors reported.</pre>
<p class="muted">Signal-only analysis. No automatic trading. Confidence is a model score, not a guaranteed win probability. Verify results using historical testing before relying on any signal.</p>
</section>
<footer class="foot">QX QUANT · M1 CLOSED-CANDLE ANALYSIS · NO AUTO TRADING</footer>
</main>
<script>
const $=id=>document.getElementById(id);
let previousPairs="",lastRunning=true;
async function post(url){
 const r=await fetch(url,{method:"POST",cache:"no-store"});
 const data=await r.json().catch(()=>({}));
 if(!r.ok)throw new Error(data.error||"HTTP "+r.status);
 return data;
}
async function generateSignal(){
 const b=$("generate");b.disabled=true;b.textContent="SCANNING...";
 try{await post("/api/generate");$("message").textContent="Scan requested. Waiting for next scanner cycle...";}
 catch(e){$("message").textContent=String(e);}
 finally{setTimeout(()=>{b.disabled=false;b.textContent="⚡ SCAN NOW";},1800);}
}
async function toggleRun(){
 try{
  if(lastRunning){await post("/api/stop");}
  else{await post("/api/start");}
  await load();
 }catch(e){$("error").textContent=String(e);}
}
function showWait(message){
 $("result").className="signal";
 $("result").innerHTML="<div class='arrow'>⌛</div><div class='direction'>WAIT</div><div class='callput'>NO CONFIRMED SIGNAL</div><div class='pairname'></div><div class='hint'>Waiting for valid candle confirmation</div>";
 $("result").querySelector(".pairname").textContent=message||"No current signal";
 $("confidence").textContent="--";$("agreement").textContent="--";$("entry").textContent="--";$("candle").textContent="--";
}
function safeText(el,value){el.textContent=value==null?"--":String(value);}
function renderEngines(votes){
 const box=$("engines");box.replaceChildren();
 const labels={smart:"SMART ENGINE",ensemble:"ENSEMBLE ENGINE",pa:"PRICE ACTION",rule:"RULE ENGINE",ai_sensor:"AI SENSOR",discipline:"DISCIPLINE FILTER"};
 Object.keys(labels).forEach(key=>{
  const v=votes&&votes[key]||{};
  const card=document.createElement("div");card.className="engine";
  const title=document.createElement("strong");title.textContent=labels[key];
  const state=document.createElement("span");
  const action=(v.action||"WAIT").toUpperCase();
  state.textContent=action+(v.confidence!=null?" · "+v.confidence+"%":"");
  if(action==="CALL")state.className="green";else if(action==="PUT")state.className="red";else state.className="gold";
  const note=document.createElement("div");note.className="muted";note.textContent=v.note||v.role||"No detail";
  card.append(title,state,note);box.append(card);
 });
}
function render(data){
 const connected=data.connection==="CONNECTED";
 $("connection").innerHTML="<i class='dot'></i><span></span>";
 $("connection").querySelector("span").textContent=(data.connection||"UNKNOWN")+" · M1";
 $("connection").style.color=connected?"#39f2b2":"#f8d477";
 lastRunning=!!data.running;
 $("runToggle").textContent=lastRunning?"PAUSE SCAN":"RESUME SCAN";
 ["pairs","candles","ticks","scanned","up","down","ready","cycles"].forEach((id,i)=>{
  const vals=[data.pair_count,data.candles,data.ticks,data.scanned,data.call_count,data.put_count,data.ready,data.scan_count];
  safeText($(id),vals[i]??0);
 });
 $("message").textContent=data.busy?"AI ENGINES ANALYZING...":(data.message||"Waiting");
 $("telegram").textContent="Telegram alerts: "+(data.telegram_ready?"CONFIGURED":"NOT CONFIGURED");
 $("error").textContent=data.error||"No errors reported.";
 const pairs=data.pairs||[],pairKey=pairs.join("|");
 if(pairKey!==previousPairs){
  const select=$("pair"),old=select.value;
  select.replaceChildren(new Option("ALL OTC PAIRS","ALL"));
  pairs.forEach(p=>select.add(new Option(p,p)));
  if([...select.options].some(o=>o.value===old))select.value=old;
  previousPairs=pairKey;
 }
 const selected=$("pair").value;
 const rows=(data.signals||[]).filter(s=>selected==="ALL"||s.pair===selected);
 const best=rows[0];
 if(best){
  const up=best.signal==="CALL"||best.direction==="UP";
  $("result").className="signal "+(up?"up":"down");
  $("result").innerHTML="<div class='arrow'></div><div class='direction'></div><div class='callput'></div><div class='pairname'></div><div class='hint'>Weighted core-engine consensus · M1</div>";
  $("result").querySelector(".arrow").textContent=up?"⬆":"⬇";
  $("result").querySelector(".direction").textContent=up?"UP":"DOWN";
  $("result").querySelector(".callput").textContent=up?"CALL":"PUT";
  $("result").querySelector(".pairname").textContent=best.pair+" · LIVE OTC";
  safeText($("confidence"),best.confidence+"%");
  safeText($("agreement"),best.agreement+"%");
  safeText($("entry"),best.entry_in==null?"--":best.entry_in+" sec");
  safeText($("candle"),best.candles);
  renderEngines(best.votes||{});
 }else{showWait(selected==="ALL"?"No confirmed UP/DOWN signal yet": "No confirmed signal for "+selected);renderEngines({});}
 const body=$("signals");body.replaceChildren();
 if(!rows.length){const tr=body.insertRow();const td=tr.insertCell();td.colSpan=4;td.textContent="No confirmed UP/DOWN signals";}
 else rows.forEach(s=>{
  const tr=body.insertRow();
  [s.pair,s.direction|| (s.signal==="CALL"?"UP":"DOWN"),(s.confidence??0)+"%",(s.agreement??0)+"%"].forEach((v,i)=>{
   const td=tr.insertCell();td.textContent=v;if(i===1)td.className=s.signal==="CALL"?"green":"red";
  });
 });
 const hist=$("history");hist.replaceChildren();
 if(!(data.history||[]).length){const tr=hist.insertRow();const td=tr.insertCell();td.colSpan=4;td.textContent="No signal history yet";}
 else (data.history||[]).slice(0,30).forEach(item=>{
  const tr=hist.insertRow();
  const t=item.time?new Date(item.time*1000).toLocaleTimeString():"--";
  [t,item.pair,item.direction||"--",(item.confidence??0)+"%"].forEach((v,i)=>{
   const td=tr.insertCell();td.textContent=v;if(i===2)td.className=item.signal==="CALL"?"green":"red";
  });
 });
}
async function load(){
 try{
  const r=await fetch("/api/state?pair="+encodeURIComponent($("pair").value),{cache:"no-store"});
  if(!r.ok)throw new Error("State API HTTP "+r.status);
  render(await r.json());
 }catch(e){
  $("connection").textContent="● CONNECTION ERROR";
  $("connection").style.color="#ff668a";
  $("error").textContent=String(e);
 }
}
$("pair").addEventListener("change",load);
load();setInterval(load,2000);
</script>
</body></html>"""


class Handler(BaseHTTPRequestHandler):
    def send_json(self, data, status=200, content_type=None):
        body = data.encode("utf-8") if isinstance(data, str) else json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type or "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            return self.send_json(HTML, content_type="text/html; charset=utf-8")
        if path == "/health":
            return self.send_json({"ok": True})
        if path == "/api/state":
            selected = parse_qs(urlparse(self.path).query).get("pair", ["ALL"])[0]
            return self.send_json(bot.state(selected))
        self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path
        if path in ("/api/start", "/api/generate"):
            bot.running = True
            bot.request_scan.set()
            return self.send_json({"ok": True, "message": "Scan requested"})
        if path == "/api/stop":
            bot.running = False
            bot.request_scan.clear()
            return self.send_json({"ok": True, "running": False})
        if path == "/api/telegram-test":
            if not telegram_ready():
                return self.send_json({"ok": False, "error": "Telegram not configured"}, 400)
            try:
                return self.send_json({"ok": bool(send_test())})
            except Exception as exc:
                return self.send_json({"ok": False, "error": str(exc)}, 500)
        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


def main():
    threading.Thread(target=bot.feed_loop, daemon=True, name="market-feed").start()
    threading.Thread(target=bot.scan_loop, daemon=True, name="signal-scanner").start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("QUOTEX AI SIGNAL DASHBOARD STARTED:", PORT, flush=True)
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