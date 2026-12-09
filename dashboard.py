#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - INSTANT OTC SIGNAL DASHBOARD
Signal only. No auto trading. No guaranteed results.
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


def quick_signal(rows):
    """
    Short-term tick momentum preview.
    This is EARLY direction, not a confirmed prediction.
    """
    if not rows or len(rows) < 5:
        return None

    try:
        prices = [float(x[1]) for x in rows[-20:]]
        if len(prices) < 5 or any(x <= 0 for x in prices):
            return None

        first = prices[0]
        last = prices[-1]
        change = (last - first) / first * 100

        # Average movement helps reduce tiny price noise.
        moves = [
            prices[i] - prices[i - 1]
            for i in range(1, len(prices))
        ]

        positive = sum(1 for x in moves if x > 0)
        negative = sum(1 for x in moves if x < 0)
        total = max(1, positive + negative)

        balance = abs(positive - negative) / total

        if change > 0:
            direction = "UP"
        elif change < 0:
            direction = "DOWN"
        else:
            direction = "WAIT"

        if direction == "WAIT":
            return None

        # Do not describe a weak/noisy move as high confidence.
        confidence = min(
            68,
            50 + balance * 12 + min(abs(change) * 1000, 6)
        )

        return {
            "direction": direction,
            "confidence": round(confidence, 1),
            "change": round(change, 6),
            "ticks": len(prices),
            "type": "EARLY MOMENTUM",
            "note": "Live tick movement; not a confirmed signal."
        }

    except Exception:
        return None


class Bot:

    def __init__(self):
        self.store = CandleStore(
            os.environ.get("CANDLE_DB", "data/candles.db")
        )

        self.feed = None
        self.assets = []

        self.running = True
        self.busy = False
        self.error = ""

        self.report = {}
        self.preview = []
        self.history = deque(maxlen=100)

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
                assets=None,
                periods=[PERIOD],
                store=self.store,
                wait_instruments=75,
                verbose=True,
            )

            status = candidate.status() or {}
            assets = list(candidate.assets or [])

            if not status.get("connected") or not assets:
                raise RuntimeError(
                    "Market feed not ready: " + str(status)
                )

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

    def make_previews(self):
        with self.lock:
            feed = self.feed
            assets = list(self.assets)

        if not assets:
            assets = self.store.get_assets()

        results = []

        if feed:
            for pair in assets:
                try:
                    ticks = feed.get_tick_history(pair, 20)
                    item = quick_signal(ticks)

                    if item:
                        item["pair"] = pair
                        item["signal"] = item["direction"]
                        results.append(item)

                except Exception as exc:
                    print("PREVIEW ERROR:", pair, repr(exc), flush=True)

        results.sort(
            key=lambda x: x["confidence"],
            reverse=True
        )

        return results

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return

        self.busy = True

        try:
            # Fast direction from live tick movement.
            previews = self.make_previews()

            # Full analysis from completed candles.
            report = scan_all(
                self.store,
                periods=[PERIOD],
                engine="hybrid",
                top=200,
                include_neutral=True,
            )

            if not isinstance(report, dict):
                report = {"signals": [], "error": "Invalid scanner response"}

            now = time.time()

            confirmed = []

            for row in report.get("signals", []):
                if not isinstance(row, dict):
                    continue

                action = str(row.get("action", "")).upper()

                if action not in ("CALL", "PUT"):
                    continue

                if not row.get("enough"):
                    continue

                pair = str(row.get("asset") or row.get("symbol") or "")
                direction = "UP" if action == "CALL" else "DOWN"

                item = {
                    "pair": pair,
                    "direction": direction,
                    "signal": action,
                    "confidence": pct(row.get("confidence")),
                    "type": "CONFIRMED HYBRID",
                    "time": now,
                    "candles": row.get("candles", 0),
                    "note": row.get("note", ""),
                    "entry_in": row.get("entry_in"),
                    "preview": False,
                }

                confirmed.append(item)

                key = (
                    pair,
                    action,
                    int(row.get("entry_at") or 0)
                )

                if pair and key not in getattr(self, "_seen", set()):
                    if not hasattr(self, "_seen"):
                        self._seen = set()

                    self._seen.add(key)

                    try:
                        send_signal(row)
                    except Exception as exc:
                        print("TELEGRAM ERROR:", repr(exc), flush=True)

            # Confirmed signals are always preferred.
            confirmed.sort(
                key=lambda x: x["confidence"],
                reverse=True
            )

            with self.lock:
                self.report = report
                self.preview = previews
                self.last_scan = now
                self.scan_count += 1

                for item in confirmed:
                    if not any(
                        h.get("pair") == item["pair"]
                        and h.get("time") == item["time"]
                        for h in self.history
                    ):
                        self.history.appendleft(item)

                if report.get("error"):
                    self.error = str(report["error"])
                elif report.get("errors"):
                    self.error = "\n".join(
                        map(str, report["errors"][:4])
                    )
                elif report.get("scanned"):
                    self.error = ""

            print(
                "SCAN:",
                "PREVIEW", len(previews),
                "CONFIRMED", len(confirmed),
                "READY", report.get("ready", 0),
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

    def state(self, selected="ALL"):
        with self.lock:
            feed = self.feed
            assets = list(self.assets)
            report = dict(self.report)
            previews = list(self.preview)
            history = list(self.history)
            running = self.running
            busy = self.busy
            error = self.error

        status = {}

        if feed:
            try:
                status = feed.status() or {}
            except Exception:
                pass

        confirmed = []

        for row in report.get("signals", []):
            if not isinstance(row, dict):
                continue

            action = str(row.get("action", "")).upper()

            if action not in ("CALL", "PUT") or not row.get("enough"):
                continue

            pair = str(row.get("asset") or row.get("symbol") or "")

            if selected != "ALL" and pair != selected:
                continue

            confirmed.append({
                "pair": pair,
                "direction": "UP" if action == "CALL" else "DOWN",
                "signal": action,
                "confidence": pct(row.get("confidence")),
                "type": "CONFIRMED HYBRID",
                "entry_in": row.get("entry_in"),
                "candles": row.get("candles", 0),
                "preview": False,
            })

        selected_previews = [
            x for x in previews
            if selected == "ALL" or x["pair"] == selected
        ]

        # Confirmed signal first; early momentum if no confirmed signal.
        visible = confirmed if confirmed else selected_previews

        if visible:
            message = (
                "CONFIRMED SIGNAL AVAILABLE"
                if confirmed else
                "EARLY LIVE MOMENTUM AVAILABLE"
            )
        elif busy:
            message = "ANALYZING LIVE MARKET..."
        else:
            message = "WAITING FOR LIVE TICK DATA"

        return {
            "running": running,
            "busy": busy,
            "connection": (
                "CONNECTED" if status.get("connected")
                else "ERROR" if error else "STARTING"
            ),
            "timeframe": "M1",
            "engine": "HYBRID + LIVE MOMENTUM",
            "pairs": assets,
            "pair_count": len(assets),
            "candles": self.store.total,
            "ticks": self.store.tick_total,
            "scanned": report.get("scanned", 0),
            "ready": report.get("ready", 0),
            "waiting": report.get("waiting", 0),
            "call_count": report.get("call_count", 0),
            "put_count": report.get("put_count", 0),
            "signals": visible,
            "confirmed": confirmed,
            "previews": selected_previews,
            "history": history,
            "message": message,
            "scan_count": self.scan_count,
            "telegram_ready": telegram_ready(),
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


HTML = r"""
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#07111e">
<title>QX Quant Instant Signal</title>
<style>
*{box-sizing:border-box}
body{margin:0;padding:14px;background:#07111e;color:#f5f8ff;font-family:Arial,sans-serif}
main{max-width:850px;margin:auto}
header{text-align:center;padding:18px 5px}
.logo{color:#39d8f1;font-size:12px;letter-spacing:4px;font-weight:bold}
h1{font-size:clamp(27px,7vw,42px);margin:10px 0}
.sub,.muted{color:#9eb1c9;font-size:11px;line-height:1.6}
.status{display:inline-block;margin-top:12px;padding:9px 14px;border:1px solid #34516c;border-radius:30px;color:#ffd166;font-size:12px}
.panel{background:#111f31;border:1px solid #2b415c;border-radius:17px;padding:15px;margin:12px 0}
.pt{font-size:12px;font-weight:bold;letter-spacing:1px;margin-bottom:12px}
select,button{width:100%;min-height:52px;border-radius:12px;padding:12px;background:#1a3048;color:white;border:1px solid #395675;font-size:14px}
button{background:linear-gradient(100deg,#087da8,#515fd8);border:0;font-weight:bold}
button:disabled{opacity:.5}
.actions{display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-top:9px}
.secondary{background:#20334a;border:1px solid #405773}
.signal{min-height:270px;border:2px solid #65718a;border-radius:20px;background:#172438;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:18px}
.signal.up{border-color:#20e3a2;background:linear-gradient(145deg,#064c3d,#102b31);color:#8affd6}
.signal.down{border-color:#ff557b;background:linear-gradient(145deg,#581b37,#27172e);color:#ffabc0}
.arrow{font-size:43px}
.direction{font-size:clamp(78px,21vw,120px);font-weight:1000;line-height:1}
.callput{font-size:18px;letter-spacing:3px;font-weight:bold;margin-top:9px}
.pair{font-size:13px;color:white;margin-top:12px}
.hint{font-size:11px;color:#b8c7d8;margin-top:9px}
.stats{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:10px}
.stat{background:#192b40;border:1px solid #2c4560;border-radius:12px;padding:12px}
.stat span{font-size:9px;color:#9eb1c9;letter-spacing:1px}
.stat b{display:block;font-size:21px;margin-top:6px;overflow-wrap:anywhere}
.green{color:#20e3a2}.red{color:#ff557b}
table{width:100%;border-collapse:collapse;font-size:12px}
td,th{text-align:left;padding:11px 6px;border-bottom:1px solid #2b415c}
th{color:#9eb1c9;font-size:10px}
.tablewrap{overflow-x:auto}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:160px;overflow:auto;font-size:11px}
footer{text-align:center;color:#8498b0;font-size:10px;padding:20px}
@media(min-width:650px){.stats{grid-template-columns:repeat(4,1fr)}body{padding:22px}}
</style>
</head>
<body>
<main>
<header>
<div class="logo">QX QUANT SYSTEM</div>
<h1>INSTANT AI SIGNAL</h1>
<div class="sub">LIVE OTC · M1 · ANALYSIS ONLY</div>
<div id="connection" class="status">CONNECTING...</div>
</header>

<section class="panel">
<div class="pt">MARKET CONTROL</div>
<select id="pair"><option value="ALL">ALL OTC PAIRS</option></select>
<div class="actions">
<button id="generate" onclick="scanNow()">⚡ START / GET SIGNAL</button>
<button id="toggle" class="secondary" onclick="toggleRun()">PAUSE SCAN</button>
</div>
<p id="message" class="muted">Connecting to live market...</p>
</section>

<section class="panel">
<div class="pt">LIVE UP / DOWN SIGNAL</div>
<div id="result" class="signal">
<div class="arrow">⌛</div>
<div class="direction">WAIT</div>
<div class="callput">WAITING FOR DATA</div>
<div class="pair">Collecting live ticks</div>
<div class="hint">Press START to request a scan</div>
</div>
<div class="stats">
<div class="stat"><span>SIGNAL TYPE</span><b id="kind">WAIT</b></div>
<div class="stat"><span>MOMENTUM SCORE</span><b id="confidence">--</b></div>
<div class="stat"><span>PAIR</span><b id="selected">--</b></div>
<div class="stat"><span>ENTRY TIMER</span><b id="entry">--</b></div>
</div>
</section>

<section class="panel">
<div class="pt">LIVE SYSTEM</div>
<div class="stats">
<div class="stat"><span>OTC PAIRS</span><b id="pairs">0</b></div>
<div class="stat"><span>SAVED CANDLES</span><b id="candles">0</b></div>
<div class="stat"><span>LIVE TICKS</span><b id="ticks">0</b></div>
<div class="stat"><span>PAIRS SCANNED</span><b id="scanned">0</b></div>
<div class="stat"><span>CONFIRMED READY</span><b id="ready">0</b></div>
<div class="stat"><span>UP</span><b id="up" class="green">0</b></div>
<div class="stat"><span>DOWN</span><b id="down" class="red">0</b></div>
<div class="stat"><span>SCAN CYCLES</span><b id="cycles">0</b></div>
</div>
</section>

<section class="panel">
<div class="pt">SIGNAL LIST</div>
<div class="tablewrap">
<table>
<thead><tr><th>PAIR</th><th>DIRECTION</th><th>SCORE</th><th>TYPE</th></tr></thead>
<tbody id="signals"><tr><td colspan="4">Waiting...</td></tr></tbody>
</table>
</div>
</section>

<section class="panel">
<div class="pt">SIGNAL HISTORY</div>
<div class="tablewrap">
<table>
<thead><tr><th>TIME</th><th>PAIR</th><th>DIRECTION</th><th>TYPE</th></tr></thead>
<tbody id="history"><tr><td colspan="4">No history</td></tr></tbody>
</table>
</div>
</section>

<section class="panel">
<div class="pt">SYSTEM DIAGNOSTICS</div>
<p id="telegram" class="muted">Telegram: checking...</p>
<pre id="error">No errors reported.</pre>
<p class="muted">EARLY MOMENTUM is a short-term market movement estimate, not a confirmed prediction. Confirmed signals require completed candles and engine agreement. No auto trading. No guaranteed results.</p>
</section>
<footer>QX QUANT · SIGNAL ONLY · NO AUTO TRADING</footer>
</main>

<script>
const $=id=>document.getElementById(id);
let lastRunning=true;
let oldPairs="";

async function post(url){
 const r=await fetch(url,{method:"POST",cache:"no-store"});
 const d=await r.json().catch(()=>({}));
 if(!r.ok)throw Error(d.error||"HTTP "+r.status);
 return d;
}

async function scanNow(){
 const b=$("generate");
 b.disabled=true;
 b.textContent="SCANNING...";
 try{
  await post("/api/generate");
  $("message").textContent="Scan requested. Reading live market movement...";
  await load();
  setTimeout(load,900);
  setTimeout(load,2200);
 }catch(e){
  $("message").textContent=String(e);
 }finally{
  setTimeout(()=>{
   b.disabled=false;
   b.textContent="⚡ START / GET SIGNAL";
  },1200);
 }
}

async function toggleRun(){
 try{
  await post(lastRunning?"/api/stop":"/api/start");
  await load();
 }catch(e){$("error").textContent=String(e)}
}

function showWait(message){
 $("result").className="signal";
 $("result").querySelector(".arrow").textContent="⌛";
 $("result").querySelector(".direction").textContent="WAIT";
 $("result").querySelector(".callput").textContent="NO LIVE DIRECTION";
 $("result").querySelector(".pair").textContent=message||"Waiting for ticks";
 $("result").querySelector(".hint").textContent="Check live feed connection";
 $("kind").textContent="WAIT";
 $("confidence").textContent="--";
 $("selected").textContent="--";
 $("entry").textContent="--";
}

function render(d){
 $("connection").textContent=(d.connection||"UNKNOWN")+" · M1";
 $("connection").style.color=d.connection==="CONNECTED"?"#20e3a2":"#ffd166";

 lastRunning=!!d.running;
 $("toggle").textContent=lastRunning?"PAUSE SCAN":"RESUME SCAN";

 const values={
  pairs:d.pair_count,
  candles:d.candles,
  ticks:d.ticks,
  scanned:d.scanned,
  ready:d.ready,
  up:d.call_count,
  down:d.put_count,
  cycles:d.scan_count
 };

 Object.keys(values).forEach(k=>$(k).textContent=values[k]??0);

 $("message").textContent=d.message||"Waiting";
 $("telegram").textContent="Telegram alerts: "+(d.telegram_ready?"CONFIGURED":"NOT CONFIGURED");
 $("error").textContent=d.error||"No errors reported.";

 const pairs=d.pairs||[];
 const key=pairs.join("|");

 if(key!==oldPairs){
  const select=$("pair");
  const previous=select.value;
  select.replaceChildren(new Option("ALL OTC PAIRS","ALL"));
  pairs.forEach(p=>select.add(new Option(p,p)));
  if([...select.options].some(o=>o.value===previous))select.value=previous;
  oldPairs=key;
 }

 const rows=d.signals||[];
 const best=rows[0];

 if(best){
  const up=best.direction==="UP";
  $("result").className="signal "+(up?"up":"down");
  $("result").querySelector(".arrow").textContent=up?"⬆":"⬇";
  $("result").querySelector(".direction").textContent=best.direction;
  $("result").querySelector(".callput").textContent=up?"CALL":"PUT";
  $("result").querySelector(".pair").textContent=best.pair;
  $("result").querySelector(".hint").textContent=best.type||"LIVE SIGNAL";
  $("kind").textContent=best.type||"LIVE";
  $("confidence").textContent=(best.confidence??"--")+"%";
  $("selected").textContent=best.pair;
  $("entry").textContent=best.entry_in==null?"--":best.entry_in+" sec";
 }else{
  showWait(d.message);
 }

 const body=$("signals");
 body.replaceChildren();

 if(!rows.length){
  const tr=body.insertRow();
  const td=tr.insertCell();
  td.colSpan=4;
  td.textContent="No direction yet";
 }else{
  rows.forEach(s=>{
   const tr=body.insertRow();
   [s.pair,s.direction,(s.confidence??0)+"%",s.type||"EARLY"].forEach((v,i)=>{
    const td=tr.insertCell();
    td.textContent=v;
    if(i===1)td.className=s.direction==="UP"?"green":"red";
   });
  });
 }

 const hist=$("history");
 hist.replaceChildren();

 if(!(d.history||[]).length){
  const tr=hist.insertRow();
  const td=tr.insertCell();
  td.colSpan=4;
  td.textContent="No history";
 }else{
  d.history.slice(0,25).forEach(x=>{
   const tr=hist.insertRow();
   const t=x.time?new Date(x.time*1000).toLocaleTimeString():"--";
   [t,x.pair,x.direction,x.type||"--"].forEach((v,i)=>{
    const td=tr.insertCell();
    td.textContent=v;
    if(i===2)td.className=x.direction==="UP"?"green":"red";
   });
  });
 }
}

async function load(){
 try{
  const pair=$("pair").value;
  const r=await fetch("/api/state?pair="+encodeURIComponent(pair),{cache:"no-store"});
  if(!r.ok)throw Error("API HTTP "+r.status);
  render(await r.json());
 }catch(e){
  $("connection").textContent="CONNECTION ERROR";
  $("error").textContent=String(e);
 }
}

$("pair").addEventListener("change",load);
load();
setInterval(load,2000);
</script>
</body>
</html>
"""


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
            return self.send_data({
                "ok": True,
                "engine": "hybrid-live-momentum",
                "timeframe": "M1"
            })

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
                "message": "Instant scan requested"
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
        name="scanner"
    ).start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)

    print("QX QUANT INSTANT DASHBOARD STARTED:", PORT, flush=True)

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