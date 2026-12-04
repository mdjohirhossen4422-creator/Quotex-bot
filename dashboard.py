#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX SMART AI DASHBOARD
Uses the existing public MarketQX feed + candle_store + SmartEngine.
Signal-only: no broker login, no auto trading, no guaranteed outcomes.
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
    except (TypeError, ValueError):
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
                old, self.feed = self.feed, candidate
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

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return
        self.busy = True
        try:
            # Number 1 engine: regime-aware SmartEngine only.
            report = scan_all(
                self.store, periods=[PERIOD], engine="smart",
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
                item = {
                    "time": now, "pair": pair, "signal": action,
                    "direction": "UP" if action == "CALL" else "DOWN",
                    "confidence": pct(row.get("confidence")),
                    "regime": row.get("regime") or "—",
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
                "SMART SCAN:", "PAIRS", report.get("scanned", 0),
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
                "regime": row.get("regime") or "—",
                "entry_in": row.get("entry_in"),
                "candles": row.get("candles", 0),
                "note": row.get("note", ""),
                "reasons": row.get("reasons", []),
                "votes": {"smart": {
                    "action": action,
                    "confidence": pct(row.get("confidence")),
                    "note": row.get("note") or "Smart Engine"
                }},
            })
        signals.sort(key=lambda x: x["confidence"], reverse=True)
        return {
            "running": running, "busy": busy,
            "connection": "CONNECTED" if feed_status.get("connected") else "ERROR" if error else "STARTING",
            "timeframe": "M1", "engine": "SMART ENGINE",
            "pairs": assets, "pair_count": len(assets),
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
<meta name="theme-color" content="#080d18">
<title>Quotex Smart AI</title>
<style>
:root{color-scheme:dark;--bg:#080d18;--panel:#111c2d;--line:#263b54;--muted:#9db0c8;--cyan:#42d9ef;--green:#20e3a2;--red:#ff557b;--gold:#ffd166;--purple:#ad91ff}
*{box-sizing:border-box}body{margin:0;padding:13px;background:radial-gradient(ellipse at 50% -10%,#173b53,#080d18 65%);color:#f4f8ff;font-family:Arial,sans-serif}
.wrap{max-width:1000px;margin:auto}header{text-align:center;padding:17px 5px}.logo{color:var(--cyan);letter-spacing:4px;font-weight:bold;font-size:12px}h1{font-size:clamp(27px,7vw,42px);margin:9px 0}.sub{color:var(--muted);font-size:11px;letter-spacing:1.2px}
.status{display:inline-flex;gap:8px;margin-top:12px;padding:8px 13px;border:1px solid var(--line);border-radius:30px;background:#101d2c;font-size:12px;color:var(--gold)}
.dot{width:8px;height:8px;border-radius:50%;background:currentColor;box-shadow:0 0 12px currentColor}
.panel{background:linear-gradient(145deg,#142238,#0f1928);border:1px solid var(--line);border-radius:17px;padding:15px;margin:12px 0;box-shadow:0 10px 30px #0003}
.pt{font-size:12px;font-weight:bold;letter-spacing:1.3px;color:#dceaff;margin-bottom:12px}
.controls{display:grid;grid-template-columns:1fr;gap:9px}select,button{width:100%;min-height:47px;border-radius:12px;padding:11px 13px;color:white;background:#172a40;border:1px solid #35516d;font-size:14px}
button{background:linear-gradient(100deg,#087eaa,#5264db);border:0;font-weight:bold}button.secondary{background:#1b2b40;border:1px solid #35516d}
.actions{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.signal{min-height:235px;border:2px solid #6a5a34;border-radius:19px;background:linear-gradient(145deg,#302819,#171c2a);display:flex;flex-direction:column;justify-content:center;align-items:center;text-align:center;padding:18px}
.signal.up{border-color:var(--green);background:linear-gradient(145deg,#064c3d,#102b31);color:#8affd6;box-shadow:0 0 25px #20e3a233}
.signal.down{border-color:var(--red);background:linear-gradient(145deg,#581b37,#27172e);color:#ffabc0;box-shadow:0 0 25px #ff557b33}
.arrow{font-size:43px}.direction{font-size:clamp(72px,19vw,112px);font-weight:1000;line-height:1}.callput{font-size:20px;letter-spacing:3px;font-weight:bold;margin-top:6px}.pairname{font-size:13px;margin-top:12px;color:#fff}.hint{font-size:11px;color:var(--muted);margin-top:8px}
.stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-top:10px}.stat{background:#17263a;border:1px solid #2a405a;border-radius:12px;padding:12px}.stat span{font-size:9px;color:var(--muted);letter-spacing:1px}.stat b{display:block;font-size:22px;margin-top:6px;overflow-wrap:anywhere}
.green{color:var(--green)}.red{color:var(--red)}.gold{color:var(--gold)}.purple{color:var(--purple)}.muted{font-size:11px;color:var(--muted);line-height:1.6}
.chartbox{height:245px;position:relative;background:#0a1422;border:1px solid #263b54;border-radius:12px;overflow:hidden}.chartbox canvas{width:100%;height:100%;display:block}.chartnote{display:flex;justify-content:space-between;color:var(--muted);font-size:10px;margin-top:7px}
.tablewrap{overflow-x:auto}table{width:100%;border-collapse:collapse;min-width:430px;font-size:12px}th,td{text-align:left;padding:11px 7px;border-bottom:1px solid #263b54}th{font-size:10px;color:var(--muted)}
.engine{background:#17263a;border:1px solid #2a405a;border-radius:12px;padding:12px}.engine strong{font-size:11px}.engine span{display:block;margin-top:7px;font-size:14px;color:var(--cyan)}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:220px;overflow:auto;font-size:11px;color:#d4e2f5}
.foot{text-align:center;color:#7f93ab;font-size:10px;padding:14px 5px 24px}
@media(min-width:650px){body{padding:22px}.controls{grid-template-columns:1.4fr 1fr}.stats{grid-template-columns:repeat(4,1fr)}}
</style>
</head>
<body><main class="wrap">
<header><div class="logo">QX • QUANT SYSTEM</div><h1>QUOTEX SMART AI</h1><div class="sub">REGIME-AWARE SMART ENGINE · LIVE OTC · M1</div><div id="connection" class="status"><i class="dot"></i><span>CONNECTING...</span></div></header>
<section class="panel"><div class="pt">MARKET CONTROL</div><div class="controls"><select id="pair"><option value="ALL">ALL OTC PAIRS</option></select><div class="actions"><button id="generate" onclick="scanNow()">⚡ SCAN NOW</button><button class="secondary" id="toggle" onclick="toggleRun()">PAUSE SCAN</button></div></div><p id="message" class="muted">Connecting to live OTC feed...</p></section>
<section class="panel"><div class="pt">SMART ENGINE SIGNAL</div><div id="result" class="signal"><div class="arrow">⌛</div><div class="direction">WAIT</div><div class="callput">NO CONFIRMED SIGNAL</div><div class="pairname">Collecting completed M1 candles</div><div class="hint">ADX + ATR + EMA + MACD + breakout confirmation</div></div><div class="stats"><div class="stat"><span>MODEL CONFIDENCE</span><b id="confidence" class="purple">--</b></div><div class="stat"><span>MARKET REGIME</span><b id="regime">--</b></div><div class="stat"><span>ENTRY COUNTDOWN</span><b id="entry">--</b></div><div class="stat"><span>CANDLES FOR PAIR</span><b id="count">--</b></div></div></section>
<section class="panel"><div class="pt">LIVE M1 CANDLE CHART</div><div class="chartbox"><canvas id="chart"></canvas></div><div class="chartnote"><span id="chartPair">Select a pair</span><span>OHLC · M1</span></div></section>
<section class="panel"><div class="pt">LIVE SYSTEM METRICS</div><div class="stats"><div class="stat"><span>OTC PAIRS</span><b id="pairs">0</b></div><div class="stat"><span>SAVED CANDLES</span><b id="candles">0</b></div><div class="stat"><span>LIVE TICKS</span><b id="ticks">0</b></div><div class="stat"><span>PAIRS SCANNED</span><b id="scanned">0</b></div><div class="stat"><span>UP SIGNALS</span><b id="up" class="green">0</b></div><div class="stat"><span>DOWN SIGNALS</span><b id="down" class="red">0</b></div><div class="stat"><span>READY PAIRS</span><b id="ready">0</b></div><div class="stat"><span>SCAN CYCLES</span><b id="cycles">0</b></div></div></section>
<section class="panel"><div class="pt">AVAILABLE SMART SIGNALS</div><div class="tablewrap"><table><thead><tr><th>PAIR</th><th>DIRECTION</th><th>CONFIDENCE</th><th>REGIME</th></tr></thead><tbody id="signals"><tr><td colspan="4">Waiting...</td></tr></tbody></table></div></section>
<section class="panel"><div class="pt">SIGNAL HISTORY</div><div class="tablewrap"><table><thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>CONFIDENCE</th></tr></thead><tbody id="history"><tr><td colspan="4">No signal history yet</td></tr></tbody></table></div></section>
<section class="panel"><div class="pt">SMART ENGINE DIAGNOSTICS</div><div id="engine" class="engine"><strong>SMART ENGINE</strong><span>WAITING</span><p class="muted">Requires sufficient M1 candle history and a valid trend/range setup.</p></div><p id="telegram" class="muted">Telegram: checking...</p><pre id="error">No errors reported.</pre><p class="muted">Signal-only. No automatic trading. Confidence is a model score, not a guaranteed win probability. Market outcomes are uncertain.</p></section>
<footer class="foot">QX QUANT · SMART M1 ANALYSIS · NO AUTO TRADING</footer></main>
<script>
const $=id=>document.getElementById(id);let previousPairs="",lastRunning=true,chartTimer=null;
async function post(url){const r=await fetch(url,{method:"POST",cache:"no-store"});const d=await r.json().catch(()=>({}));if(!r.ok)throw Error(d.error||"HTTP "+r.status);return d}
async function scanNow(){const b=$("generate");b.disabled=true;b.textContent="SCANNING...";try{await post("/api/generate");$("message").textContent="Smart scan requested";}catch(e){$("message").textContent=String(e)}finally{setTimeout(()=>{b.disabled=false;b.textContent="⚡ SCAN NOW"},1500)}}
async function toggleRun(){try{await post(lastRunning?"/api/stop":"/api/start");await load()}catch(e){$("error").textContent=String(e)}}
function wait(msg){$("result").className="signal";$("result").innerHTML="<div class='arrow'>⌛</div><div class='direction'>WAIT</div><div class='callput'>NO CONFIRMED SIGNAL</div><div class='pairname'></div><div class='hint'>Smart Engine is waiting for a valid setup</div>";$("result").querySelector(".pairname").textContent=msg||"No confirmed signal";$("confidence").textContent="--";$("regime").textContent="--";$("entry").textContent="--"}
function render(d){const connected=d.connection==="CONNECTED";$("connection").querySelector("span").textContent=(d.connection||"UNKNOWN")+" · M1";$("connection").style.color=connected?"#20e3a2":"#ffd166";lastRunning=!!d.running;$("toggle").textContent=lastRunning?"PAUSE SCAN":"RESUME SCAN";const ids=["pairs","candles","ticks","scanned","up","down","ready","cycles"],vals=[d.pair_count,d.candles,d.ticks,d.scanned,d.call_count,d.put_count,d.ready,d.scan_count];ids.forEach((id,i)=>$(id).textContent=vals[i]??0);$("message").textContent=d.busy?"SMART ENGINE ANALYZING...":(d.message||"Waiting");$("telegram").textContent="Telegram alerts: "+(d.telegram_ready?"CONFIGURED":"NOT CONFIGURED");$("error").textContent=d.error||"No errors reported.";const ps=d.pairs||[],key=ps.join("|");if(key!==previousPairs){const sel=$("pair"),old=sel.value;sel.replaceChildren(new Option("ALL OTC PAIRS","ALL"));ps.forEach(p=>sel.add(new Option(p,p)));if([...sel.options].some(o=>o.value===old))sel.value=old;previousPairs=key}const selected=$("pair").value,rows=(d.signals||[]).filter(s=>selected==="ALL"||s.pair===selected),best=rows[0];if(best){const up=best.signal==="CALL";$("result").className="signal "+(up?"up":"down");$("result").innerHTML="<div class='arrow'></div><div class='direction'></div><div class='callput'></div><div class='pairname'></div><div class='hint'>Smart Engine · "+(best.regime||"market setup")+"</div>";$("result").querySelector(".arrow").textContent=up?"⬆":"⬇";$("result").querySelector(".direction").textContent=up?"UP":"DOWN";$("result").querySelector(".callput").textContent=best.signal;$("result").querySelector(".pairname").textContent=best.pair+" · LIVE OTC";$("confidence").textContent=best.confidence+"%";$("regime").textContent=best.regime||"--";$("entry").textContent=best.entry_in==null?"--":best.entry_in+" sec";$("count").textContent=best.candles;$("engine").querySelector("span").textContent=best.signal+" · "+best.confidence+"%";$("engine").querySelector("p").textContent=best.note||((best.reasons||[]).join(" · "));}else{wait(selected==="ALL"?"No confirmed UP/DOWN signal yet":"No signal for "+selected);$("count").textContent="--";$("engine").querySelector("span").textContent="WAIT";$("engine").querySelector("p").textContent=d.message||"Collecting M1 candles."}const body=$("signals");body.replaceChildren();if(!rows.length){const tr=body.insertRow(),td=tr.insertCell();td.colSpan=4;td.textContent="No confirmed Smart Engine signals"}else rows.forEach(s=>{const tr=body.insertRow();[s.pair,s.direction,s.confidence+"%",s.regime||"--"].forEach((v,i)=>{const td=tr.insertCell();td.textContent=v;if(i===1)td.className=s.signal==="CALL"?"green":"red"})});const hist=$("history");hist.replaceChildren();if(!(d.history||[]).length){const tr=hist.insertRow(),td=tr.insertCell();td.colSpan=4;td.textContent="No signal history yet"}else d.history.slice(0,30).forEach(x=>{const tr=hist.insertRow(),t=x.time?new Date(x.time*1000).toLocaleTimeString():"--";[t,x.pair,x.direction||"--",(x.confidence??0)+"%"].forEach((v,i)=>{const td=tr.insertCell();td.textContent=v;if(i===2)td.className=x.signal==="CALL"?"green":"red"})})}
async function drawChart(){const pair=$("pair").value;if(pair==="ALL"){$("chartPair").textContent="Select an individual OTC pair to view candles";return}try{const r=await fetch("/api/candles?pair="+encodeURIComponent(pair)+"&limit=80",{cache:"no-store"});const d=await r.json();paint(d.candles||[]);$("chartPair").textContent=pair+" · "+(d.candles||[]).length+" candles"}catch(e){$("chartPair").textContent="Chart unavailable: "+e}}
function paint(cs){const canvas=$("chart"),rect=canvas.getBoundingClientRect(),ratio=window.devicePixelRatio||1;canvas.width=Math.max(1,rect.width*ratio);canvas.height=Math.max(1,rect.height*ratio);const ctx=canvas.getContext("2d");ctx.scale(ratio,ratio);const w=rect.width,h=rect.height;ctx.clearRect(0,0,w,h);ctx.strokeStyle="#20354b";ctx.lineWidth=1;for(let i=1;i<5;i++){const y=h*i/5;ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(w,y);ctx.stroke()}if(!cs.length){ctx.fillStyle="#9db0c8";ctx.font="12px Arial";ctx.fillText("Waiting for M1 candle history...",14,h/2);return}const lo=Math.min(...cs.map(c=>Number(c[4]))),hi=Math.max(...cs.map(c=>Number(c[3]))),span=hi-lo||1,pad=15,plotH=h-2*pad,step=w/cs.length,bw=Math.max(2,step*.58);cs.forEach((c,i)=>{const x=i*step+step/2,o=Number(c[1]),cl=Number(c[2]),high=Number(c[3]),low=Number(c[4]),y=v=>pad+(hi-v)/span*plotH,up=cl>=o;ctx.strokeStyle=up?"#20e3a2":"#ff557b";ctx.fillStyle=ctx.strokeStyle;ctx.beginPath();ctx.moveTo(x,y(high));ctx.lineTo(x,y(low));ctx.stroke();const top=y(Math.max(o,cl)),bottom=y(Math.min(o,cl));ctx.fillRect(x-bw/2,top,bw,Math.max(1,bottom-top))});ctx.fillStyle="#9db0c8";ctx.font="10px Arial";ctx.fillText(hi.toPrecision(6),5,11);ctx.fillText(lo.toPrecision(6),5,h-4)}
async function load(){try{const r=await fetch("/api/state?pair="+encodeURIComponent($("pair").value),{cache:"no-store"});if(!r.ok)throw Error("State API HTTP "+r.status);render(await r.json())}catch(e){$("connection").querySelector("span").textContent="CONNECTION ERROR";$("error").textContent=String(e)}}
$("pair").addEventListener("change",()=>{load();drawChart()});load();drawChart();setInterval(load,2000);setInterval(drawChart,5000);window.addEventListener("resize",drawChart);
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
            return self.send_data({"ok": True, "engine": "smart"})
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
            return self.send_data({"ok": True, "message": "Smart scan requested"})
        if path == "/api/stop":
            bot.running = False
            bot.request_scan.clear()
            return self.send_data({"ok": True, "running": False})
        if path == "/api/telegram-test":
            if not telegram_ready():
                return self.send_data({"ok": False, "error": "Telegram not configured"}, status=400)
            try:
                return self.send_data({"ok": bool(send_test())})
            except Exception as exc:
                return self.send_data({"ok": False, "error": str(exc)}, status=500)
        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


def main():
    threading.Thread(target=bot.feed_loop, daemon=True, name="market-feed").start()
    threading.Thread(target=bot.scan_loop, daemon=True, name="smart-scanner").start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("QUOTEX SMART AI DASHBOARD STARTED:", PORT, flush=True)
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