#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX ULTRA AI SIGNAL DASHBOARD
Live OTC M1 | 10 Engine | Signal Only
No automatic trading.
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

        self.store = CandleStore(
            os.environ.get("CANDLE_DB", "data/candles.db")
        )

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

    # ---------------- FEED ----------------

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

            print(
                "MARKET CONNECTED:",
                len(assets),
                "OTC PAIRS",
                flush=True
            )

        except Exception:

            self.error = traceback.format_exc()

            print(
                "FEED ERROR:",
                self.error,
                flush=True
            )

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

    # ---------------- SCANNER ----------------

    def scan_once(self):

        if not self.scan_lock.acquire(blocking=False):
            return

        self.busy = True

        try:

            report = scan_all(
                self.store,
                periods=[PERIOD],
                engine="hybrid",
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

                action = str(
                    row.get("action", "NEUTRAL")
                ).upper()

                if action not in ("CALL", "PUT"):
                    continue

                pair = str(
                    row.get("asset")
                    or row.get("symbol")
                    or ""
                )

                entry = int(row.get("entry_at") or 0)

                key = (pair, action, entry)

                if key in self.seen:
                    continue

                self.seen.add(key)

                if len(self.seen) > 5000:
                    self.seen.clear()

                values = row.get("values") or {}

                item = {
                    "time": now,
                    "pair": pair,
                    "signal": action,
                    "direction": (
                        "UP" if action == "CALL" else "DOWN"
                    ),
                    "confidence": pct(row.get("confidence")),
                    "agreement": pct(values.get("agreement")),
                }

                fresh.append(item)

                try:
                    send_signal(row)
                except Exception as exc:
                    print("TELEGRAM ERROR:", repr(exc))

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
                "SCAN:",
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

    # ---------------- STATE ----------------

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

                "pair": pair,

                "signal": action,

                "direction": (
                    "UP" if action == "CALL" else "DOWN"
                ),

                "confidence": pct(row.get("confidence")),

                "agreement": pct(values.get("agreement")),

                "entry_in": row.get("entry_in"),

                "expiry_in": row.get("expires_in"),

                "candles": row.get("candles", 0),

                "note": row.get("note", ""),

                "votes": values.get("engine_votes", {})

            })

        signals.sort(
            key=lambda x: x["confidence"],
            reverse=True
        )

        return {

            "running": running,

            "busy": busy,

            "connection": (
                "CONNECTED" if feed_status.get("connected")
                else "ERROR" if error
                else "STARTING"
            ),

            "timeframe": "M1",

            "pairs": assets,

            "pair_count": len(assets),

            "candles": self.store.total,

            "ticks": self.store.tick_total,

            "scanned": report.get("scanned", 0),

            "ready": report.get("ready", 0),

            "waiting": report.get("waiting", 0),

            "signal_count": report.get("signal_count", 0),

            "call_count": report.get("call_count", 0),

            "put_count": report.get("put_count", 0),

            "signals": signals,

            "history": history,

            "message": report.get(
                "message", "WAITING FOR LIVE CANDLES"
            ),

            "last_scan": self.last_scan,

            "scan_count": self.scan_count,

            "telegram_ready": telegram_ready(),

            "error": error[-2000:]

        }


bot = Bot()


# ---------------- FRONTEND ----------------

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#080d19">
<title>QUOTEX ULTRA AI</title>

<style>

*{box-sizing:border-box}

body{
 margin:0;
 background:#080d19;
 color:#fff;
 font-family:Arial,sans-serif;
 padding:15px;
}

.container{
 max-width:850px;
 margin:auto;
}

.header{
 text-align:center;
 padding:18px;
}

.header h1{
 color:#00e6a0;
 font-size:27px;
 margin:5px;
}

.muted{color:#94a3b8;font-size:12px}

.card{
 background:#111c30;
 border:1px solid #253650;
 border-radius:15px;
 padding:16px;
 margin:12px 0;
}

.row{
 display:flex;
 justify-content:space-between;
 align-items:center;
 gap:10px;
}

select,button{
 width:100%;
 padding:14px;
 border-radius:10px;
 border:1px solid #344761;
 background:#17243a;
 color:white;
 font-size:15px;
 margin-top:9px;
}

button{
 background:#00b982;
 color:#001b13;
 font-weight:bold;
 border:0;
 cursor:pointer;
}

button:disabled{opacity:.5}

.stats{
 display:grid;
 grid-template-columns:repeat(2,1fr);
 gap:10px;
}

.stat{
 background:#17243a;
 padding:13px;
 border-radius:10px;
}

.stat b{
 display:block;
 font-size:23px;
 margin-top:7px;
}

.signal-grid{
 display:grid;
 grid-template-columns:1fr 1fr;
 gap:12px;
}

.signal{
 padding:22px 8px;
 text-align:center;
 border-radius:13px;
 min-height:115px;
}

.up{
 background:#063e32;
 border:1px solid #00e6a0;
 color:#00e6a0;
}

.down{
 background:#491c2b;
 border:1px solid #ff526e;
 color:#ff526e;
}

.signal h2{font-size:30px;margin:8px}

.wait{
 text-align:center;
 color:#fbbf24;
 padding:24px;
 background:#29220f;
 border-radius:12px;
}

table{
 width:100%;
 border-collapse:collapse;
 font-size:12px;
}

td,th{
 padding:11px 5px;
 border-bottom:1px solid #29364b;
 text-align:left;
}

.good{color:#00e6a0}
.bad{color:#ff526e}
.yellow{color:#fbbf24}

.small{font-size:11px;color:#94a3b8}

</style>
</head>

<body>
<div class="container">

<div class="header">
<h1>QUOTEX ULTRA AI</h1>
<div class="muted">10 ENGINE HYBRID • LIVE OTC • M1</div>
<p id="connection" class="yellow">CONNECTING...</p>
</div>

<div class="card">
<div class="row">
<b>SELECT OTC MARKET</b>
<span class="small">LIVE PAIR</span>
</div>

<select id="pair">
<option value="ALL">ALL OTC PAIRS</option>
</select>

<button id="generate" onclick="generateSignal()">
GENERATE LIVE SIGNAL
</button>

<p id="message" class="small">Waiting for market data...</p>
</div>

<div class="card">
<h3>AI SIGNAL RESULT</h3>

<div id="result" class="wait">
WAITING FOR SIGNAL
</div>

<div class="stats" style="margin-top:12px">
<div class="stat">
<span class="small">CONFIDENCE SCORE</span>
<b id="confidence">--</b>
</div>

<div class="stat">
<span class="small">ENGINE AGREEMENT</span>
<b id="agreement">--</b>
</div>

<div class="stat">
<span class="small">ENTRY COUNTDOWN</span>
<b id="entry">--</b>
</div>

<div class="stat">
<span class="small">CANDLE COUNT</span>
<b id="candle">--</b>
</div>
</div>
</div>

<div class="card">
<h3>LIVE MARKET STATUS</h3>
<div class="stats">
<div class="stat">OTC PAIRS<b id="pairs">0</b></div>
<div class="stat">CANDLES<b id="candles">0</b></div>
<div class="stat">TICKS<b id="ticks">0</b></div>
<div class="stat">SCANNED<b id="scanned">0</b></div>
<div class="stat">UP SIGNALS<b id="up" class="good">0</b></div>
<div class="stat">DOWN SIGNALS<b id="down" class="bad">0</b></div>
</div>
</div>

<div class="card">
<h3>AVAILABLE SIGNALS</h3>
<div style="overflow-x:auto">
<table>
<thead>
<tr>
<th>PAIR</th>
<th>DIRECTION</th>
<th>CONFIDENCE</th>
<th>AGREEMENT</th>
</tr>
</thead>
<tbody id="signals">
<tr><td colspan="4">Waiting...</td></tr>
</tbody>
</table>
</div>
</div>

<div class="card">
<h3>SIGNAL HISTORY</h3>
<div style="overflow-x:auto">
<table>
<thead>
<tr>
<th>TIME</th>
<th>PAIR</th>
<th>SIGNAL</th>
<th>SCORE</th>
</tr>
</thead>
<tbody id="history">
<tr><td colspan="4">No history yet</td></tr>
</tbody>
</table>
</div>
</div>

<div class="card">
<h3>ENGINE STATUS</h3>
<div id="engines" class="small">
Waiting for analysis...
</div>
</div>

<div class="card">
<h3>SYSTEM MESSAGE</h3>
<p id="error" class="small">No errors</p>
<p class="small">
Signal-only analysis. No automatic trading.
No guaranteed win rate. Verify every signal.
</p>
</div>

</div>

<script>

const $ = id => document.getElementById(id);

let current = null;
let previousPairs = "";

async function post(url){
 const r = await fetch(url,{method:"POST"});
 return await r.json();
}

async function generateSignal(){

 const btn = $("generate");

 btn.disabled = true;
 btn.textContent = "ANALYZING MARKET...";

 try{

  await post("/api/generate");

  $("message").textContent =
   "New scan requested. Waiting for analysis...";

 }catch(e){

  $("message").textContent = String(e);

 }

 setTimeout(()=>{
  btn.disabled=false;
  btn.textContent="GENERATE LIVE SIGNAL";
 },3000);

}

function render(data){

 current=data;

 $("connection").textContent =
  "● "+data.connection+" • M1";

 $("connection").className =
  data.connection==="CONNECTED"?"good":"yellow";

 $("pairs").textContent=data.pair_count;
 $("candles").textContent=data.candles;
 $("ticks").textContent=data.ticks;
 $("scanned").textContent=data.scanned;

 $("up").textContent=data.call_count;
 $("down").textContent=data.put_count;

 $("message").textContent =
  data.busy?"AI ANALYZING...":data.message;

 $("error").textContent =
  data.error||"No errors";

 const pairList=(data.pairs||[]).join("|");

 if(pairList!==previousPairs){

  const select=$("pair");
  const old=select.value;

  select.innerHTML='<option value="ALL">ALL OTC PAIRS</option>';

  (data.pairs||[]).forEach(p=>{

   const op=document.createElement("option");
   op.value=p;
   op.textContent=p;
   select.appendChild(op);

  });

  if([...select.options].some(x=>x.value===old)){
   select.value=old;
  }

  previousPairs=pairList;
 }

 const selected=$("pair").value;

 const rows=(data.signals||[]).filter(s=>
  selected==="ALL"||s.pair===selected
 );

 const best=rows.find(s=>
  s.signal==="CALL"||s.signal==="PUT"
 );

 if(best){

  const up=best.signal==="CALL";

  $("result").className="signal "+(up?"up":"down");

  $("result").innerHTML=
   "<h2>"+(up?"▲ UP / CALL":"▼ DOWN / PUT")+"</h2>"+
   "<b>"+best.pair+"</b><br>"+
   "<span class='small'>LIVE M1 SIGNAL</span>";

  $("confidence").textContent=best.confidence+"%";
  $("agreement").textContent=best.agreement+"%";
  $("entry").textContent=
   best.entry_in===null?"--":best.entry_in+" sec";

  $("candle").textContent=best.candles;

  $("engines").textContent=
   JSON.stringify(best.votes||{},null,2);

 }else{

  $("result").className="wait";
  $("result").textContent=
   "WAIT • NO CONFIRMED SIGNAL";

  $("confidence").textContent="--";
  $("agreement").textContent="--";
  $("entry").textContent="--";
  $("candle").textContent="--";

  $("engines").textContent=
   "Insufficient candles or engine agreement.";

 }

 const tbody=$("signals");
 tbody.innerHTML="";

 if(!rows.length){

  tbody.innerHTML=
   "<tr><td colspan='4'>No confirmed UP/DOWN signal</td></tr>";

 }else{

  rows.forEach(s=>{

   const tr=document.createElement("tr");

   const direction=s.signal==="CALL"?"UP":"DOWN";

   tr.innerHTML=
    "<td></td><td></td><td></td><td></td>";

   tr.children[0].textContent=s.pair;
   tr.children[1].textContent=direction;
   tr.children[1].className=
    s.signal==="CALL"?"good":"bad";

   tr.children[2].textContent=s.confidence+"%";
   tr.children[3].textContent=s.agreement+"%";

   tbody.appendChild(tr);

  });

 }

 const hist=$("history");
 hist.innerHTML="";

 if(!(data.history||[]).length){

  hist.innerHTML="<tr><td colspan='4'>No signals yet</td></tr>";

 }else{

  data.history.forEach(h=>{

   const tr=document.createElement("tr");

   const t=new Date(h.time*1000).toLocaleTimeString();

   tr.innerHTML="<td></td><td></td><td></td><td></td>";

   tr.children[0].textContent=t;
   tr.children[1].textContent=h.pair;
   tr.children[2].textContent=h.direction;
   tr.children[2].className=
    h.signal==="CALL"?"good":"bad";
   tr.children[3].textContent=h.confidence+"%";

   hist.appendChild(tr);

  });

 }

}

async function load(){

 try{

  const pair=$("pair").value;

  const r=await fetch(
   "/api/state?pair="+encodeURIComponent(pair),
   {cache:"no-store"}
  );

  if(!r.ok)throw new Error("API "+r.status);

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


# ---------------- HTTP SERVER ----------------

class Handler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200, content_type=None):

        body = (
            data.encode("utf-8")
            if isinstance(data, str)
            else json.dumps(data, ensure_ascii=False).encode("utf-8")
        )

        self.send_response(status)

        self.send_header(
            "Content-Type",
            content_type or "application/json; charset=utf-8"
        )

        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))

        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):

        path = urlparse(self.path).path

        if path in ("/", "/index.html"):

            return self.send_json(
                HTML,
                content_type="text/html; charset=utf-8"
            )

        if path == "/health":

            return self.send_json({"ok": True})

        if path == "/api/state":

            query = parse_qs(urlparse(self.path).query)
            selected = query.get("pair", ["ALL"])[0]

            return self.send_json(bot.state(selected))

        self.send_error(404)

    def do_POST(self):

        path = urlparse(self.path).path

        if path in ("/api/start", "/api/generate"):

            bot.running = True
            bot.request_scan.set()

            return self.send_json({
                "ok": True,
                "message": "Scan requested"
            })

        if path == "/api/stop":

            bot.running = False
            bot.request_scan.clear()

            return self.send_json({
                "ok": True,
                "running": False
            })

        if path == "/api/telegram-test":

            if not telegram_ready():
                return self.send_json(
                    {"ok": False, "error": "Telegram not configured"},
                    400
                )

            try:
                ok = send_test()
                return self.send_json({"ok": bool(ok)})
            except Exception as exc:
                return self.send_json(
                    {"ok": False, "error": str(exc)}, 500
                )

        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


# ---------------- START ----------------

def main():

    threading.Thread(
        target=bot.feed_loop,
        daemon=True,
        name="market-feed"
    ).start()

    threading.Thread(
        target=bot.scan_loop,
        daemon=True,
        name="signal-scanner"
    ).start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        Handler
    )

    print(
        "QUOTEX ULTRA AI STARTED:",
        PORT,
        flush=True
    )

    try:
        server.serve_forever()

    finally:

        if bot.feed:

            try:
                bot.feed.close()
            except Exception:
                pass

        bot.store.close()


if __name__ == "__main__":
    main()