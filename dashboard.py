#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX ULTRA AI DASHBOARD
Live OTC M1 | Signal Only | No Auto Trading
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

    # MARKET FEED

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

    # SIGNAL SCANNER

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
                    "agreement": pct(values.get("agreement"))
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

    # API STATE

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
                "candles": row.get("candles", 0),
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
                "message",
                "WAITING FOR LIVE CANDLES"
            ),

            "last_scan": self.last_scan,
            "scan_count": self.scan_count,
            "telegram_ready": telegram_ready(),
            "error": error[-2000:]
        }


bot = Bot()


# MOBILE DASHBOARD

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>

<meta charset="UTF-8">

<meta name="viewport"
content="width=device-width,initial-scale=1">

<meta name="theme-color" content="#080d19">

<title>QUOTEX ULTRA AI</title>

<style>

*{
 box-sizing:border-box;
}

body{
 margin:0;
 padding:12px;
 background:#080d19;
 color:white;
 font-family:Arial,sans-serif;
}

.container{
 max-width:760px;
 margin:auto;
}

.header{
 text-align:center;
 padding:16px 5px;
}

.header h1{
 font-size:28px;
 color:#00e6a0;
 margin:5px;
}

.muted{
 color:#94a3b8;
 font-size:12px;
}

.card{
 background:#111c30;
 border:1px solid #263650;
 border-radius:18px;
 padding:16px;
 margin:13px 0;
}

select,button{
 width:100%;
 padding:16px;
 border-radius:12px;
 border:1px solid #344761;
 background:#17243a;
 color:white;
 font-size:16px;
 margin-top:10px;
}

button{
 background:#00c58b;
 color:#001b13;
 font-weight:bold;
 border:0;
 cursor:pointer;
}

button:disabled{
 opacity:.5;
}

.signal{
 min-height:250px;
 border-radius:22px;
 display:flex;
 flex-direction:column;
 justify-content:center;
 align-items:center;
 text-align:center;
 padding:20px;
 margin-top:15px;
 border:2px solid transparent;
}

.direction{
 font-size:clamp(65px,18vw,105px);
 font-weight:900;
 line-height:1.1;
}

.arrow{
 font-size:60px;
 line-height:1;
}

.callput{
 font-size:26px;
 font-weight:bold;
 margin-top:8px;
}

.pair{
 font-size:15px;
 margin-top:12px;
}

.up{
 background:linear-gradient(145deg,#064c36,#032b25);
 color:#52ffc0;
 border-color:#00e6a0;
 box-shadow:0 0 22px #00e6a033;
}

.down{
 background:linear-gradient(145deg,#5b172b,#300e20);
 color:#ff8296;
 border-color:#ff526e;
 box-shadow:0 0 22px #ff526e33;
}

.wait{
 background:#29220f;
 color:#ffd166;
 border-color:#8b6b1b;
}

.stats{
 display:grid;
 grid-template-columns:repeat(2,1fr);
 gap:10px;
 margin-top:12px;
}

.stat{
 background:#17243a;
 padding:14px;
 border-radius:12px;
}

.stat b{
 display:block;
 font-size:24px;
 margin-top:7px;
}

.small{
 color:#94a3b8;
 font-size:11px;
}

.good{color:#00e6a0;}
.bad{color:#ff627b;}
.yellow{color:#ffd166;}

table{
 width:100%;
 border-collapse:collapse;
 font-size:12px;
}

td,th{
 padding:12px 5px;
 border-bottom:1px solid #29364b;
 text-align:left;
}

.note{
 font-size:11px;
 color:#94a3b8;
 line-height:1.6;
}

pre{
 white-space:pre-wrap;
 word-break:break-word;
 color:#b9c8dd;
 font-size:11px;
}

@media(min-width:600px){
 body{padding:20px;}
 .stats{grid-template-columns:repeat(4,1fr);}
}

</style>
</head>

<body>

<div class="container">

<div class="header">

<h1>QUOTEX ULTRA AI</h1>

<div class="muted">
10 ENGINE HYBRID • LIVE OTC • M1
</div>

<p id="connection" class="yellow">
CONNECTING...
</p>

</div>


<div class="card">

<b>SELECT OTC MARKET</b>

<select id="pair">
<option value="ALL">ALL OTC PAIRS</option>
</select>

<button id="generate" onclick="generateSignal()">
⚡ GENERATE SIGNAL
</button>

<p id="message" class="small">
Waiting for live market data...
</p>

</div>


<div class="card">

<div class="row">
<b>LIVE AI SIGNAL RESULT</b>
</div>

<div id="result" class="signal wait">

<div class="direction">WAIT</div>

<div class="callput">
WAITING FOR SIGNAL
</div>

<div class="pair">
Market data is loading
</div>

</div>


<div class="stats">

<div class="stat">
<span class="small">CONFIDENCE</span>
<b id="confidence">--</b>
</div>

<div class="stat">
<span class="small">ENGINE AGREEMENT</span>
<b id="agreement">--</b>
</div>

<div class="stat">
<span class="small">ENTRY TIME</span>
<b id="entry">--</b>
</div>

<div class="stat">
<span class="small">CANDLES</span>
<b id="candle">--</b>
</div>

</div>

</div>


<div class="card">

<h3>LIVE MARKET STATUS</h3>

<div class="stats">

<div class="stat">
OTC PAIRS
<b id="pairs">0</b>
</div>

<div class="stat">
CANDLES
<b id="candles">0</b>
</div>

<div class="stat">
TICKS
<b id="ticks">0</b>
</div>

<div class="stat">
SCANNED
<b id="scanned">0</b>
</div>

<div class="stat">
UP SIGNALS
<b id="up" class="good">0</b>
</div>

<div class="stat">
DOWN SIGNALS
<b id="down" class="bad">0</b>
</div>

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
<tr>
<td colspan="4">Waiting...</td>
</tr>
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
<tr>
<td colspan="4">No history yet</td>
</tr>
</tbody>

</table>

</div>
</div>


<div class="card">

<h3>ENGINE STATUS</h3>

<pre id="engines">Waiting for analysis...</pre>

</div>


<div class="card">

<h3>SYSTEM MESSAGE</h3>

<p id="error" class="small">No errors</p>

<p class="note">
Signal-only analysis. No automatic trading.
Confidence is not a guaranteed win probability.
Always verify signals before making decisions.
</p>

</div>

</div>


<script>

const $ = id => document.getElementById(id);

let previousPairs = "";

async function post(url){

 const response = await fetch(url,{
  method:"POST"
 });

 if(!response.ok){
  throw new Error("API "+response.status);
 }

 return await response.json();
}


async function generateSignal(){

 const button=$("generate");

 button.disabled=true;
 button.textContent="ANALYZING MARKET...";

 try{

  await post("/api/generate");

  $("message").textContent=
   "Scan requested. Waiting for analysis...";

 }catch(error){

  $("message").textContent=String(error);

 }finally{

  setTimeout(()=>{
   button.disabled=false;
   button.textContent="⚡ GENERATE SIGNAL";
  },3000);

 }

}


function showWait(message){

 $("result").className="signal wait";

 $("result").innerHTML=
  "<div class='direction'>WAIT</div>"+
  "<div class='callput'>NO CONFIRMED SIGNAL</div>"+
  "<div class='pair'>"+message+"</div>";

 $("confidence").textContent="--";
 $("agreement").textContent="--";
 $("entry").textContent="--";
 $("candle").textContent="--";

 $("engines").textContent=
  "Waiting for valid market analysis.";

}


function render(data){

 $("connection").textContent=
  "● "+data.connection+" • M1";

 $("connection").className=
  data.connection==="CONNECTED"?"good":"yellow";

 $("pairs").textContent=data.pair_count;
 $("candles").textContent=data.candles;
 $("ticks").textContent=data.ticks;
 $("scanned").textContent=data.scanned;

 $("up").textContent=data.call_count;
 $("down").textContent=data.put_count;

 $("message").textContent=
  data.busy?"AI ANALYZING...":data.message;

 $("error").textContent=data.error||"No errors";


 // Pair dropdown

 const pairList=(data.pairs||[]).join("|");

 if(pairList!==previousPairs){

  const select=$("pair");
  const old=select.value;

  select.innerHTML=
   '<option value="ALL">ALL OTC PAIRS</option>';

  (data.pairs||[]).forEach(pair=>{

   const option=document.createElement("option");
   option.value=pair;
   option.textContent=pair;
   select.appendChild(option);

  });

  if([...select.options].some(x=>x.value===old)){
   select.value=old;
  }

  previousPairs=pairList;

 }


 // Signals

 const selected=$("pair").value;

 const rows=(data.signals||[]).filter(signal=>
  selected==="ALL"||signal.pair===selected
 );

 const best=rows.find(signal=>
  signal.signal==="CALL"||signal.signal==="PUT"
 );


 if(best){

  const isUp=best.signal==="CALL";

  $("result").className=
   "signal "+(isUp?"up":"down");

  $("result").innerHTML=
   "<div class='arrow'>"+(isUp?"⬆":"⬇")+"</div>"+
   "<div class='direction'>"+(isUp?"UP":"DOWN")+"</div>"+
   "<div class='callput'>"+(isUp?"CALL":"PUT")+"</div>"+
   "<div class='pair'>"+best.pair+" • LIVE M1</div>";

  $("confidence").textContent=
   best.confidence+"%";

  $("agreement").textContent=
   best.agreement+"%";

  $("entry").textContent=
   best.entry_in==null?"--":best.entry_in+" sec";

  $("candle").textContent=best.candles??"--";

  $("engines").textContent=
   JSON.stringify(best.votes||{},null,2);

 }else{

  showWait(
   "Insufficient candles or no confirmed direction."
  );

 }


 // Signal table

 const tbody=$("signals");
 tbody.innerHTML="";

 if(!rows.length){

  tbody.innerHTML=
   "<tr><td colspan='4'>No confirmed UP/DOWN signal</td></tr>";

 }else{

  rows.forEach(signal=>{

   const tr=document.createElement("tr");

   const values=[
    signal.pair,
    signal.signal==="CALL"?"UP":"DOWN",
    signal.confidence+"%",
    signal.agreement+"%"
   ];

   values.forEach(value=>{
    const td=document.createElement("td");
    td.textContent=value;
    tr.appendChild(td);
   });

   tr.children[1].className=
    signal.signal==="CALL"?"good":"bad";

   tbody.appendChild(tr);

  });

 }


 // History

 const history=$("history");
 history.innerHTML="";

 if(!(data.history||[]).length){

  history.innerHTML=
   "<tr><td colspan='4'>No history yet</td></tr>";

 }else{

  data.history.forEach(item=>{

   const tr=document.createElement("tr");

   const values=[
    new Date(item.time*1000).toLocaleTimeString(),
    item.pair,
    item.direction,
    item.confidence+"%"
   ];

   values.forEach(value=>{
    const td=document.createElement("td");
    td.textContent=value;
    tr.appendChild(td);
   });

   tr.children[2].className=
    item.signal==="CALL"?"good":"bad";

   history.appendChild(tr);

  });

 }

}


async function load(){

 try{

  const pair=$("pair").value;

  const response=await fetch(
   "/api/state?pair="+encodeURIComponent(pair),
   {cache:"no-store"}
  );

  if(!response.ok){
   throw new Error("API "+response.status);
  }

  render(await response.json());

 }catch(error){

  $("connection").textContent="CONNECTION ERROR";
  $("error").textContent=String(error);

 }

}


$("pair").addEventListener("change",load);

load();

setInterval(load,2000);

</script>

</body>
</html>
"""


# HTTP SERVER

class Handler(BaseHTTPRequestHandler):

    def send_json(self, data, status=200, content_type=None):

        body = (
            data.encode("utf-8")
            if isinstance(data, str)
            else json.dumps(
                data,
                ensure_ascii=False
            ).encode("utf-8")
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

            query = parse_qs(
                urlparse(self.path).query
            )

            selected = query.get("pair", ["ALL"])[0]

            return self.send_json(
                bot.state(selected)
            )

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
                    {
                        "ok": False,
                        "error": "Telegram not configured"
                    },
                    400
                )

            try:

                ok = send_test()

                return self.send_json({
                    "ok": bool(ok)
                })

            except Exception as exc:

                return self.send_json(
                    {
                        "ok": False,
                        "error": str(exc)
                    },
                    500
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

        try:
            bot.store.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()