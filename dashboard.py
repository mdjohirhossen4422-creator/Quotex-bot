#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUOTEX LIVE OTC SIGNAL DASHBOARD.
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
                assets=None,
                periods=[PERIOD],
                store=self.store,
                wait_instruments=75,
                verbose=True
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

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return

        self.busy = True
        try:
            report = scan_all(
                self.store,
                periods=[PERIOD],
                engine="smart",
                top=200,
                include_neutral=True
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
                    "time": now,
                    "pair": pair,
                    "signal": action,
                    "direction": "UP" if action == "CALL" else "DOWN",
                    "confidence": pct(row.get("confidence")),
                    "regime": row.get("regime") or "—"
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
                "SMART SCAN:",
                "PAIRS", report.get("scanned", 0),
                "READY", report.get("ready", 0),
                "UP", report.get("call_count", 0),
                "DOWN", report.get("put_count", 0),
                flush=True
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

    def tick_preview(self, selected="ALL"):
        """A provisional direction from recent live ticks, not a confirmed signal."""
        with self.lock:
            feed = self.feed
            assets = list(self.assets)

        if not feed or not assets:
            return None

        candidates = [selected] if selected != "ALL" else assets
        best = None

        for pair in candidates:
            if pair not in assets:
                continue

            try:
                ticks = feed.get_tick_history(pair, limit=12)
            except Exception:
                continue

            if len(ticks) < 6:
                continue

            prices = []
            for item in ticks:
                try:
                    price = float(item[1])
                    if price > 0:
                        prices.append(price)
                except (TypeError, ValueError, IndexError):
                    pass

            if len(prices) < 6:
                continue

            moves = [
                prices[i] - prices[i - 1]
                for i in range(1, len(prices))
            ]
            nonzero = [m for m in moves if m != 0]

            if len(nonzero) < 4:
                continue

            up = sum(1 for m in nonzero if m > 0)
            down = sum(1 for m in nonzero if m < 0)

            direction = "UP" if up > down else "DOWN"
            agreement = max(up, down) / len(nonzero)

            if agreement < 0.60:
                continue

            net = prices[-1] - prices[0]
            if net == 0 or (net > 0) != (direction == "UP"):
                continue

            confidence = min(74, max(55, round(50 + agreement * 24, 1)))

            result = {
                "pair": pair,
                "signal": "CALL" if direction == "UP" else "PUT",
                "direction": direction,
                "confidence": confidence,
                "regime": "LIVE TICK PREVIEW",
                "entry_in": None,
                "candles": 0,
                "note": "Provisional direction from recent live tick movement.",
                "reasons": [
                    "Recent live ticks available",
                    f"Direction agreement: {round(agreement * 100)}%",
                    "Not a confirmed Smart Engine signal"
                ],
                "preview": True
            }

            if best is None or confidence > best["confidence"]:
                best = result

        return best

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

            signals.append({
                "pair": pair,
                "signal": action,
                "direction": "UP" if action == "CALL" else "DOWN",
                "confidence": pct(row.get("confidence")),
                "regime": row.get("regime") or "—",
                "entry_in": row.get("entry_in"),
                "candles": row.get("candles", 0),
                "note": row.get("note", ""),
                "reasons": row.get("reasons", []),
                "preview": False
            })

        signals.sort(key=lambda x: x["confidence"], reverse=True)

        # Use live-tick preview only when no confirmed signal exists.
        if not signals:
            preview = self.tick_preview(selected)
            if preview:
                signals = [preview]

        return {
            "running": running,
            "busy": busy,
            "connection": (
                "CONNECTED" if feed_status.get("connected")
                else "ERROR" if error else "STARTING"
            ),
            "timeframe": "M1",
            "engine": "SMART ENGINE + LIVE TICK PREVIEW",
            "pairs": assets,
            "pair_count": len(assets),
            "candles": self.store.total,
            "ticks": self.store.tick_total,
            "scanned": report.get("scanned", 0),
            "ready": report.get("ready", 0),
            "waiting": report.get("waiting", 0),
            "signal_count": len(signals),
            "call_count": report.get("call_count", 0),
            "put_count": report.get("put_count", 0),
            "signals": signals,
            "history": history,
            "message": (
                "LIVE TICK PREVIEW — LOW CONFIDENCE"
                if signals and signals[0].get("preview")
                else report.get("message", "COLLECTING LIVE TICKS")
            ),
            "last_scan": self.last_scan,
            "scan_count": self.scan_count,
            "telegram_ready": telegram_ready(),
            "error": error[-2000:]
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
<title>Quotex Live AI Signal</title>
<style>
:root{color-scheme:dark;--bg:#080d18;--panel:#111c2d;--line:#263b54;--muted:#9db0c8;--green:#20e3a2;--red:#ff557b;--gold:#ffd166;--cyan:#42d9ef}
*{box-sizing:border-box}
body{margin:0;padding:13px;background:radial-gradient(ellipse at 50% -10%,#173b53,#080d18 65%);color:#f4f8ff;font-family:Arial,sans-serif}
.wrap{max-width:850px;margin:auto}
header{text-align:center;padding:18px 5px}
.logo{color:var(--cyan);letter-spacing:4px;font-size:12px;font-weight:bold}
h1{font-size:clamp(27px,7vw,42px);margin:9px 0}
.sub{color:var(--muted);font-size:11px;letter-spacing:1px}
.status{display:inline-flex;gap:8px;margin-top:12px;padding:8px 13px;border:1px solid var(--line);border-radius:30px;background:#101d2c;font-size:12px;color:var(--gold)}
.dot{width:8px;height:8px;border-radius:50%;background:currentColor}
.panel{background:linear-gradient(145deg,#142238,#0f1928);border:1px solid var(--line);border-radius:17px;padding:15px;margin:12px 0}
.pt{font-size:12px;font-weight:bold;letter-spacing:1.3px;color:#dceaff;margin-bottom:12px}
select,button{width:100%;min-height:49px;border-radius:12px;padding:11px 13px;color:white;background:#172a40;border:1px solid #35516d;font-size:14px}
button{background:linear-gradient(100deg,#087eaa,#5264db);border:0;font-weight:bold}
button:disabled{opacity:.55}
.actions{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:9px}
.secondary{background:#1b2b40;border:1px solid #35516d}
.signal{min-height:250px;border:2px solid #6a5a34;border-radius:19px;background:linear-gradient(145deg,#302819,#171c2a);display:flex;flex-direction:column;justify-content:center;align-items:center;text-align:center;padding:18px}
.signal.up{border-color:var(--green);background:linear-gradient(145deg,#064c3d,#102b31);color:#8affd6}
.signal.down{border-color:var(--red);background:linear-gradient(145deg,#581b37,#27172e);color:#ffabc0}
.arrow{font-size:42px}
.direction{font-size:clamp(76px,20vw,115px);font-weight:1000;line-height:1}
.callput{font-size:19px;letter-spacing:3px;font-weight:bold;margin-top:8px}
.pairname{font-size:13px;margin-top:12px;color:#fff}
.hint{font-size:11px;color:var(--muted);margin-top:9px}
.stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-top:10px}
.stat{background:#17263a;border:1px solid #2a405a;border-radius:12px;padding:12px}
.stat span{font-size:9px;color:var(--muted);letter-spacing:1px}
.stat b{display:block;font-size:22px;margin-top:6px;overflow-wrap:anywhere}
.green{color:var(--green)}.red{color:var(--red)}.gold{color:var(--gold)}
.muted{font-size:11px;color:var(--muted);line-height:1.6}
.tablewrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;min-width:390px;font-size:12px}
th,td{text-align:left;padding:11px 7px;border-bottom:1px solid #263b54}
th{font-size:10px;color:var(--muted)}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:180px;overflow:auto;font-size:11px;color:#d4e2f5}
.foot{text-align:center;color:#7f93ab;font-size:10px;padding:14px 5px 24px}
@media(min-width:650px){body{padding:22px}.stats{grid-template-columns:repeat(4,1fr)}}
</style>
</head>
<body>
<main class="wrap">
<header>
<div class="logo">QX • QUANT SYSTEM</div>
<h1>QUOTEX LIVE AI</h1>
<div class="sub">SMART ENGINE · LIVE OTC · M1</div>
<div id="connection" class="status"><i class="dot"></i><span>CONNECTING...</span></div>
</header>

<section class="panel">
<div class="pt">MARKET CONTROL</div>
<select id="pair"><option value="ALL">ALL OTC PAIRS</option></select>
<div class="actions">
<button id="generate" onclick="scanNow()">⚡ START / GET SIGNAL</button>
<button class="secondary" id="toggle" onclick="toggleRun()">PAUSE SCAN</button>
</div>
<p id="message" class="muted">Connecting to live OTC feed...</p>
</section>

<section class="panel">
<div class="pt">LIVE UP / DOWN SIGNAL</div>
<div id="result" class="signal">
<div class="arrow">⌛</div>
<div class="direction">WAIT</div>
<div class="callput">COLLECTING LIVE TICKS</div>
<div class="pairname">Please wait for market data</div>
<div class="hint">A provisional preview is not a confirmed prediction.</div>
</div>
<div class="stats">
<div class="stat"><span>CONFIDENCE SCORE</span><b id="confidence">--</b></div>
<div class="stat"><span>ENGINE / MODE</span><b id="regime">--</b></div>
<div class="stat"><span>ENTRY TIMER</span><b id="entry">--</b></div>
<div class="stat"><span>CANDLES</span><b id="count">--</b></div>
</div>
</section>

<section class="panel">
<div class="pt">LIVE SYSTEM METRICS</div>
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
<div class="pt">AVAILABLE SIGNALS</div>
<div class="tablewrap">
<table><thead><tr><th>PAIR</th><th>DIRECTION</th><th>SCORE</th><th>TYPE</th></tr></thead>
<tbody id="signals"><tr><td colspan="4">Waiting...</td></tr></tbody></table>
</div>
</section>

<section class="panel">
<div class="pt">SIGNAL HISTORY</div>
<div class="tablewrap">
<table><thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>SCORE</th></tr></thead>
<tbody id="history"><tr><td colspan="4">No history yet</td></tr></tbody></table>
</div>
</section>

<section class="panel">
<div class="pt">SYSTEM DIAGNOSTICS</div>
<p id="telegram" class="muted">Telegram: checking...</p>
<pre id="error">No errors reported.</pre>
<p class="muted">Signal-only. No automatic trading. A live-tick preview is provisional, has low confidence, and is not a guaranteed win probability. Market outcomes are uncertain.</p>
</section>
<footer class="foot">QX QUANT · LIVE M1 ANALYSIS · NO AUTO TRADING</footer>
</main>

<script>
const $=id=>document.getElementById(id);
let previousPairs="",lastRunning=true;

async function post(url){
 const r=await fetch(url,{method:"POST",cache:"no-store"});
 const d=await r.json().catch(()=>({}));
 if(!r.ok)throw Error(d.error||"HTTP "+r.status);
 return d;
}

async function scanNow(){
 const b=$("generate");
 b.disabled=true;
 b.textContent="STARTING...";
 try{
  await post("/api/generate");
  $("message").textContent="Scan requested. Checking recent live ticks...";
  await load();
 }catch(e){
  $("message").textContent=String(e);
 }finally{
  setTimeout(()=>{b.disabled=false;b.textContent="⚡ START / GET SIGNAL"},1200);
 }
}

async function toggleRun(){
 try{
  await post(lastRunning?"/api/stop":"/api/start");
  await load();
 }catch(e){$("error").textContent=String(e)}
}

function wait(msg){
 $("result").className="signal";
 $("result").innerHTML=
  "<div class='arrow'>⌛</div><div class='direction'>WAIT</div>"+
  "<div class='callput'>COLLECTING LIVE DATA</div>"+
  "<div class='pairname'></div><div class='hint'>No reliable direction yet</div>";
 $("result").querySelector(".pairname").textContent=msg||"Waiting for ticks";
 $("confidence").textContent="--";
 $("regime").textContent="--";
 $("entry").textContent="--";
}

function render(d){
 const connected=d.connection==="CONNECTED";
 $("connection").querySelector("span").textContent=(d.connection||"UNKNOWN")+" · M1";
 $("connection").style.color=connected?"#20e3a2":"#ffd166";

 lastRunning=!!d.running;
 $("toggle").textContent=lastRunning?"PAUSE SCAN":"RESUME SCAN";

 const ids=["pairs","candles","ticks","scanned","up","down","ready","cycles"];
 const vals=[d.pair_count,d.candles,d.ticks,d.scanned,d.call_count,d.put_count,d.ready,d.scan_count];
 ids.forEach((id,i)=>$(id).textContent=vals[i]??0);

 $("message").textContent=d.busy?"SMART ENGINE ANALYZING...":(d.message||"Waiting");
 $("telegram").textContent="Telegram alerts: "+(d.telegram_ready?"CONFIGURED":"NOT CONFIGURED");
 $("error").textContent=d.error||"No errors reported.";

 const ps=d.pairs||[];
 const key=ps.join("|");
 if(key!==previousPairs){
  const sel=$("pair"),old=sel.value;
  sel.replaceChildren(new Option("ALL OTC PAIRS","ALL"));
  ps.forEach(p=>sel.add(new Option(p,p)));
  if([...sel.options].some(o=>o.value===old))sel.value=old;
  previousPairs=key;
 }

 const selected=$("pair").value;
 const rows=(d.signals||[]).filter(s=>selected==="ALL"||s.pair===selected);
 const best=rows[0];

 if(best){
  const up=best.direction==="UP";
  const preview=!!best.preview;
  $("result").className="signal "+(up?"up":"down");
  $("result").innerHTML=
   "<div class='arrow'></div><div class='direction'></div>"+
   "<div class='callput'></div><div class='pairname'></div><div class='hint'></div>";

  $("result").querySelector(".arrow").textContent=up?"⬆":"⬇";
  $("result").querySelector(".direction").textContent=up?"UP":"DOWN";
  $("result").querySelector(".callput").textContent=up?"CALL":"PUT";
  $("result").querySelector(".pairname").textContent=best.pair+" · LIVE OTC";
  $("result").querySelector(".hint").textContent=preview
   ?"⚠ LIVE TICK PREVIEW · LOW CONFIDENCE · NOT CONFIRMED"
   :"SMART ENGINE · CONFIRMED SETUP";

  $("confidence").textContent=best.confidence+"%";
  $("regime").textContent=preview?"TICK PREVIEW":(best.regime||"SMART");
  $("entry").textContent=best.entry_in==null?"--":best.entry_in+" sec";
  $("count").textContent=best.candles??"--";
 }else{
  wait(selected==="ALL"?"Waiting for enough live ticks":"Waiting for "+selected+" ticks");
  $("count").textContent="--";
 }

 const body=$("signals");
 body.replaceChildren();

 if(!rows.length){
  const tr=body.insertRow(),td=tr.insertCell();
  td.colSpan=4;td.textContent="No direction available yet";
 }else{
  rows.forEach(s=>{
   const tr=body.insertRow();
   [s.pair,s.direction,s.confidence+"%",s.preview?"PREVIEW":"SMART"].forEach((v,i)=>{
    const td=tr.insertCell();td.textContent=v;
    if(i===1)td.className=s.direction==="UP"?"green":"red";
   });
  });
 }

 const hist=$("history");
 hist.replaceChildren();
 if(!(d.history||[]).length){
  const tr=hist.insertRow(),td=tr.insertCell();
  td.colSpan=4;td.textContent="No confirmed signal history yet";
 }else{
  d.history.slice(0,30).forEach(x=>{
   const tr=hist.insertRow();
   const t=x.time?new Date(x.time*1000).toLocaleTimeString():"--";
   [t,x.pair,x.direction||"--",(x.confidence??0)+"%"].forEach((v,i)=>{
    const td=tr.insertCell();td.textContent=v;
    if(i===2)td.className=x.direction==="UP"?"green":"red";
   });
  });
 }
}

async function load(){
 try{
  const r=await fetch("/api/state?pair="+encodeURIComponent($("pair").value),{cache:"no-store"});
  if(!r.ok)throw Error("State API HTTP "+r.status);
  render(await r.json());
 }catch(e){
  $("connection").querySelector("span").textContent="CONNECTION ERROR";
  $("error").textContent=String(e);
 }
}

$("pair").addEventListener("change",load);
load();
setInterval(load,5000);
</script>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def send_data(self, data, content_type="application/json; charset=utf-8", status=200):
        body = data.encode("utf-8") if isinstance(data, str) else json.dumps(
            data, ensure_ascii=False
        ).encode("utf-8")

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

            return self.send_data({
                "pair": pair,
                "period": PERIOD,
                "candles": bot.candles(pair, limit)
            })

        self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path in ("/api/start", "/api/generate"):
            bot.running = True
            bot.request_scan.set()
            return self.send_data({
                "ok": True,
                "message": "Live scan requested"
            })

        if path == "/api/stop":
            bot.running = False
            bot.request_scan.clear()
            return self.send_data({"ok": True, "running": False})

        if path == "/api/telegram-test":
            if not telegram_ready():
                return self.send_data(
                    {"ok": False, "error": "Telegram not configured"},
                    status=400
                )
            try:
                return self.send_data({"ok": bool(send_test())})
            except Exception as exc:
                return self.send_data(
                    {"ok": False, "error": str(exc)},
                    status=500
                )

        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


def main():
    threading.Thread(
        target=bot.feed_loop,
        daemon=True,
        name="market-feed"
    ).start()

    threading.Thread(
        target=bot.scan_loop,
        daemon=True,
        name="smart-scanner"
    ).start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("QUOTEX LIVE AI DASHBOARD STARTED:", PORT, flush=True)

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