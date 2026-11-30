#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX ULTRA AI - 10 ENGINE DASHBOARD
M1 OTC | Signal only | No automatic trading
"""

from __future__ import annotations

import json
import os
import threading
import time
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from candle_store import CandleStore, MultiFeed
from scan import scan_all
from telegram_bot import telegram_ready, send_signal, send_test


HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))

PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY_SECONDS = 30


def pct(value):
    try:
        n = float(value or 0)
        if 0 <= n <= 1:
            n *= 100
        return round(max(0, min(100, n)), 1)
    except (TypeError, ValueError):
        return 0.0


def safe_int(value, default=0):
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return default


class ScannerApp:

    def __init__(self):

        self.store = CandleStore(
            os.environ.get("CANDLE_DB", "data/candles.db")
        )

        self.feed = None
        self.feed_assets = []

        self.running = True

        self.report = {}
        self.last_scan = None
        self.last_error = ""

        self.history = deque(maxlen=100)
        self.seen = set()

        self.lock = threading.RLock()
        self.feed_lock = threading.Lock()

        # START button requests an immediate scan.
        self.scan_requested = threading.Event()

        self.scan_count = 0
        self.scan_busy = False

    # -----------------------------------------------------
    # MARKET FEED
    # -----------------------------------------------------

    def connect_feed(self):

        if not self.feed_lock.acquire(blocking=False):
            return False

        candidate = None

        try:
            print(
                "FEED: discovering OTC instruments",
                flush=True
            )

            candidate = MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=self.store,
                wait_instruments=75,
                verbose=True,
            )

            status = candidate.status() or {}

            assets = list(
                getattr(candidate, "assets", []) or []
            )

            if not status.get("connected") or not assets:

                raise RuntimeError(
                    "Feed not ready: "
                    + str(status)
                    + ", assets="
                    + str(len(assets))
                )

            with self.lock:

                old = self.feed

                self.feed = candidate
                self.feed_assets = assets
                self.last_error = ""

                candidate = None

            if old is not None:
                try:
                    old.close()
                except Exception:
                    pass

            print(
                "FEED READY:",
                len(assets),
                "OTC pairs",
                flush=True
            )

            return True

        except Exception:

            detail = traceback.format_exc()

            with self.lock:
                self.last_error = detail

            print(
                "FEED CONNECT FAILED:\n" + detail,
                flush=True
            )

            return False

        finally:

            if candidate is not None:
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

                self.connect_feed()

            else:

                try:

                    status = feed.status() or {}

                    if not status.get("connected"):

                        with self.lock:

                            if self.feed is feed:
                                self.feed = None
                                self.feed_assets = []

                        try:
                            feed.close()
                        except Exception:
                            pass

                        self.connect_feed()

                except Exception as exc:

                    with self.lock:
                        self.last_error = (
                            "Feed status error: "
                            + repr(exc)
                        )

            time.sleep(FEED_RETRY_SECONDS)

    # -----------------------------------------------------
    # SCANNER
    # -----------------------------------------------------

    def scan_once(self):

        with self.lock:
            self.scan_busy = True

        try:

            report = scan_all(
                self.store,
                periods=[PERIOD],
                engine="hybrid",
                top=200,
                include_neutral=True,
            )

            if not isinstance(report, dict):
                raise TypeError(
                    "scan_all returned non-dictionary"
                )

            now = time.time()
            fresh = []

            for row in report.get("signals") or []:

                if not isinstance(row, dict):
                    continue

                action = str(
                    row.get("action") or "NEUTRAL"
                ).upper()

                if action not in ("CALL", "PUT"):
                    continue

                asset = str(
                    row.get("asset")
                    or row.get("symbol")
                    or "?"
                )

                period = safe_int(
                    row.get("period"),
                    PERIOD
                )

                entry_at = safe_int(
                    row.get("entry_at")
                )

                key = (
                    asset,
                    period,
                    action,
                    entry_at
                )

                if key in self.seen:
                    continue

                self.seen.add(key)

                if len(self.seen) > 5000:
                    self.seen.clear()
                    self.seen.add(key)

                values = row.get("values") or {}

                item = {
                    "time": now,
                    "pair": asset,
                    "signal": action,
                    "score": pct(
                        row.get("confidence")
                    ),
                    "agreement": pct(
                        values.get("agreement")
                    ),
                    "status": "পর্যবেক্ষণে",
                }

                fresh.append(item)

                try:
                    send_signal(row)
                except Exception as exc:
                    print(
                        "TELEGRAM ERROR:",
                        repr(exc),
                        flush=True
                    )

            with self.lock:

                self.report = report
                self.last_scan = now
                self.scan_count += 1

                self.history.extendleft(
                    reversed(fresh)
                )

                err = report.get("error") or ""

                if not err and report.get("errors"):
                    err = "\n".join(
                        map(str, report["errors"][:5])
                    )

                if err:
                    self.last_error = str(err)

                elif report.get("scanned", 0):
                    self.last_error = ""

            print(
                "SCAN COMPLETE:",
                "scanned=",
                report.get("scanned", 0),
                "signals=",
                report.get("signal_count", 0),
                flush=True
            )

            return True

        except Exception:

            detail = traceback.format_exc()

            with self.lock:
                self.last_error = detail

            print(
                "SCAN ERROR:\n" + detail,
                flush=True
            )

            return False

        finally:

            with self.lock:
                self.scan_busy = False

    def scan_loop(self):

        # First scan starts immediately.
        self.scan_requested.set()

        while True:

            # Wait for either START request or normal interval.
            self.scan_requested.wait(
                SCAN_INTERVAL
            )

            self.scan_requested.clear()

            with self.lock:
                enabled = self.running

            if not enabled:
                continue

            self.scan_once()

    # -----------------------------------------------------
    # DASHBOARD STATE
    # -----------------------------------------------------

    def state(self):

        with self.lock:

            report = dict(self.report)

            history = list(self.history)

            last_scan = self.last_scan

            error = self.last_error

            running = self.running

            feed = self.feed

            assets = list(self.feed_assets)

            scan_busy = self.scan_busy

            scan_count = self.scan_count

        feed_status = {}

        if feed is not None:

            try:
                feed_status = feed.status() or {}
            except Exception as exc:
                error = (
                    error + "\n" + repr(exc)
                ).strip()

        signals = []

        calls = 0
        puts = 0

        for row in report.get("signals") or []:

            if not isinstance(row, dict):
                continue

            values = row.get("values") or {}

            action = str(
                row.get("action") or "NEUTRAL"
            ).upper()

            if action == "CALL":
                calls += 1
            elif action == "PUT":
                puts += 1

            votes = values.get("engine_votes") or {}

            signals.append({

                "pair": str(
                    row.get("asset")
                    or row.get("symbol")
                    or "?"
                ),

                "signal": (
                    action
                    if action in ("CALL", "PUT")
                    else "WAIT"
                ),

                "score": pct(
                    row.get("confidence")
                ),

                "agreement": pct(
                    values.get("agreement")
                ),

                "entry_in": safe_int(
                    row.get("entry_in")
                ),

                "votes": votes,

                "note": str(
                    row.get("note") or ""
                ),

                "candles": safe_int(
                    row.get("candles")
                ),

            })

        connected = bool(
            feed_status.get("connected")
        )

        if connected:
            connection = "CONNECTED"
        elif error:
            connection = "ERROR"
        else:
            connection = "STARTING"

        return {

            "running": running,

            "connection": connection,

            "timeframe": "M1",

            "pairs": assets,

            "pair_count": len(assets),

            "candles": self.store.total,

            "ticks": self.store.tick_total,

            "scanned": safe_int(
                report.get("scanned")
            ),

            "ready": safe_int(
                report.get("ready")
            ),

            "waiting": safe_int(
                report.get("waiting")
            ),

            "signal_count": safe_int(
                report.get("signal_count")
            ),

            "call_count": calls,

            "put_count": puts,

            "engine_votes": (
                signals[0].get("votes", {})
                if signals else {}
            ),

            "last_scan": last_scan,

            "scan_count": scan_count,

            "scan_busy": scan_busy,

            "message": str(
                report.get("message")
                or "ক্যান্ডেলের অপেক্ষায়"
            ),

            "signals": signals,

            "history": history,

            "feed": feed_status,

            "telegram_ready": telegram_ready(),

            "error": error[-2500:],

        }


app = ScannerApp()


# =========================================================
# MOBILE DASHBOARD HTML
# =========================================================

HTML = r'''<!doctype html>
<html lang="bn">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<meta name="theme-color" content="#080d1b">
<title>QUOTEX ULTRA AI</title>

<style>
:root{
 --bg:#080d1b;
 --panel:#14223b;
 --line:#29415f;
 --cyan:#48e5ff;
 --green:#35e6a5;
 --red:#ff6685;
 --gold:#ffd071;
 --muted:#9aacc7;
}

*{box-sizing:border-box}

body{
 margin:0;
 padding:12px 12px 85px;
 background:
 radial-gradient(ellipse at 10% 0%,#25365f,transparent 42%),
 var(--bg);
 color:#eef5ff;
 font-family:system-ui,Arial,sans-serif;
}

main{max-width:1100px;margin:auto}

header{text-align:center;padding:15px 0 18px}

.brand{
 font-size:clamp(23px,6vw,34px);
 font-weight:1000;
 color:var(--cyan);
 letter-spacing:1px;
}

.sub{
 font-size:10px;
 color:var(--muted);
 letter-spacing:2px;
 margin-top:5px;
}

.status{
 display:inline-block;
 margin-top:13px;
 padding:8px 14px;
 border-radius:30px;
 border:1px solid var(--line);
 background:#13223a;
 font-size:11px;
}

.connected{color:var(--green)}
.failed{color:var(--red)}

.toolbar{
 display:grid;
 grid-template-columns:1fr 1fr;
 gap:9px;
 margin-bottom:12px;
}

button{
 border:0;
 border-radius:15px;
 padding:17px 7px;
 font-weight:1000;
 font-size:14px;
 background:linear-gradient(120deg,#48e5ff,#8e91ff);
 color:#07101c;
 cursor:pointer;
}

button:disabled{opacity:.5}

.stop{
 background:linear-gradient(120deg,#a52e50,#66213d);
 color:white;
}

.secondary{
 background:#1b2b47;
 color:white;
 border:1px solid var(--line);
}

.panel{
 background:linear-gradient(145deg,#172640,#10192b);
 border:1px solid var(--line);
 border-radius:19px;
 padding:14px;
 margin-top:12px;
 box-shadow:0 8px 24px #0003;
}

.hero{
 border-color:#6353a0;
 background:linear-gradient(135deg,#202b4a,#121e34);
}

.top{
 display:flex;
 align-items:center;
 justify-content:space-between;
 gap:8px;
}

.pair{
 font-size:21px;
 font-weight:950;
 overflow-wrap:anywhere;
}

.signal{
 padding:12px;
 border-radius:14px;
 background:#253550;
 font-size:16px;
 font-weight:1000;
 text-align:center;
}

.direction{
 display:grid;
 grid-template-columns:1fr 1fr;
 gap:10px;
 margin-top:16px;
}

.direction-card{
 min-height:125px;
 border:2px solid var(--line);
 border-radius:18px;
 display:flex;
 flex-direction:column;
 align-items:center;
 justify-content:center;
 background:#0c1729;
 color:#91a3bd;
 opacity:.35;
}

.direction-card b{
 font-size:clamp(35px,10vw,55px);
 line-height:1;
}

.direction-card span{
 font-size:11px;
 font-weight:900;
 margin-top:10px;
}

.active-up{
 opacity:1!important;
 color:var(--green)!important;
 border-color:var(--green)!important;
 background:linear-gradient(145deg,#064b3a,#102b32)!important;
}

.active-down{
 opacity:1!important;
 color:var(--red)!important;
 border-color:var(--red)!important;
 background:linear-gradient(145deg,#57152a,#2a172b)!important;
}

.active-wait{
 opacity:1!important;
 color:var(--gold)!important;
 border-color:var(--gold)!important;
}

.CALL{color:var(--green)}
.PUT{color:var(--red)}
.WAIT{color:var(--gold)}

.metrics{
 display:grid;
 grid-template-columns:repeat(3,1fr);
 gap:8px;
 margin-top:12px;
}

.metric{
 background:#ffffff09;
 border:1px solid #ffffff16;
 border-radius:12px;
 padding:10px 6px;
 text-align:center;
}

.metric small{
 color:var(--muted);
 font-size:10px;
}

.metric b{
 display:block;
 font-size:18px;
 margin-top:5px;
 overflow-wrap:anywhere;
}

.grid{
 display:grid;
 grid-template-columns:repeat(2,minmax(0,1fr));
 gap:9px;
 margin-top:12px;
}

.tile{
 background:#ffffff09;
 border:1px solid #ffffff16;
 border-radius:13px;
 padding:11px;
 min-width:0;
}

.tile small{
 font-size:10px;
 color:var(--muted);
}

.tile b{
 display:block;
 font-size:20px;
 margin-top:5px;
 overflow-wrap:anywhere;
}

.cyan{color:var(--cyan)}
.green{color:var(--green)}
.gold{color:var(--gold)}

.engines{
 display:grid;
 grid-template-columns:repeat(2,minmax(0,1fr));
 gap:8px;
 margin-top:12px;
}

.engine{
 background:#0c1729;
 border:1px solid var(--line);
 border-radius:12px;
 padding:10px;
 min-width:0;
}

.engine b{font-size:11px;display:block}
.engine strong{font-size:14px;display:block;margin-top:6px}
.engine small{font-size:10px;color:var(--muted)}

table{
 width:100%;
 border-collapse:collapse;
 min-width:420px;
 font-size:11px;
}

th,td{
 text-align:left;
 padding:10px 7px;
 border-bottom:1px solid var(--line);
 white-space:nowrap;
}

th{color:var(--muted)}
.scroll{overflow:auto}

.pairs{display:flex;flex-wrap:wrap;gap:6px}

.chip{
 padding:6px 9px;
 border:1px solid var(--line);
 border-radius:20px;
 font-size:10px;
 background:#101d32;
}

.note{
 font-size:10px;
 line-height:1.7;
 color:var(--muted);
 margin-top:10px;
}

#error{
 font-size:10px;
 color:#ff879c;
 white-space:pre-wrap;
 overflow-wrap:anywhere;
 margin-top:9px;
}

nav{
 position:fixed;
 bottom:0;
 left:0;
 right:0;
 display:flex;
 justify-content:space-around;
 background:#0b1426ed;
 border-top:1px solid var(--line);
 padding:12px 3px calc(12px + env(safe-area-inset-bottom));
 backdrop-filter:blur(12px);
}

nav a{
 color:#a9bad2;
 text-decoration:none;
 font-size:10px;
}

@media(min-width:650px){
 .engines{grid-template-columns:repeat(5,1fr)}
 .grid{grid-template-columns:repeat(4,1fr)}
 .toolbar{grid-template-columns:repeat(4,1fr)}
}

@media(max-width:350px){
 .metrics{gap:4px}
 .metric{padding:7px 3px}
 .metric b{font-size:14px}
}
</style>
</head>

<body>
<main>

<header>
 <div class="brand">QUOTEX ULTRA AI</div>
 <div class="sub">10 ENGINE HYBRID • LIVE OTC • M1</div>
 <div id="status" class="status">লাইভ ফিডের অপেক্ষায়...</div>
</header>

<div class="toolbar">
 <button id="startBtn" onclick="control('start')">
  ▶ START SCAN
 </button>

 <button class="stop" onclick="control('stop')">
  ■ STOP
 </button>

 <button class="secondary" onclick="telegramTest()">
  ✉ TELEGRAM TEST
 </button>

 <button class="secondary" onclick="loadData()">
  ↻ REFRESH
 </button>
</div>

<section class="panel hero">

 <div class="top">
  <div>
   <small>সর্বশেষ সিগন্যাল</small>
   <div id="heroPair" class="pair">
    সিগন্যালের অপেক্ষায়
   </div>
  </div>

  <div id="heroSignal" class="signal WAIT">
   WAIT
  </div>
 </div>

 <div class="direction">

  <div id="upCard" class="direction-card">
   <b>↑ UP</b>
   <span>CALL • PRICE UP</span>
  </div>

  <div id="downCard" class="direction-card">
   <b>↓ DOWN</b>
   <span>PUT • PRICE DOWN</span>
  </div>

 </div>

 <div class="metrics">

  <div class="metric">
   <small>Confidence</small>
   <b id="score">—</b>
  </div>

  <div class="metric">
   <small>Agreement</small>
   <b id="agreement">—</b>
  </div>

  <div class="metric">
   <small>Entry Timer</small>
   <b id="entry">—</b>
  </div>

 </div>

 <div class="note">
  Confidence ও Agreement বিশ্লেষণমূলক স্কোর।
  এগুলো জয়ের নিশ্চয়তা নয়। Auto Trade নেই।
 </div>

</section>

<section class="grid">

 <div class="tile">
  <small>সংযুক্ত OTC পেয়ার</small>
  <b id="pairs" class="cyan">0</b>
 </div>

 <div class="tile">
  <small>মোট ক্যান্ডেল</small>
  <b id="candles">0</b>
 </div>

 <div class="tile">
  <small>মোট টিক</small>
  <b id="ticks">0</b>
 </div>

 <div class="tile">
  <small>স্ক্যান পেয়ার</small>
  <b id="scanned">0</b>
 </div>

 <div class="tile">
  <small>রেডি পেয়ার</small>
  <b id="ready" class="green">0</b>
 </div>

 <div class="tile">
  <small>অপেক্ষমাণ</small>
  <b id="waiting" class="gold">0</b>
 </div>

 <div class="tile">
  <small>CALL</small>
  <b id="calls" class="green">0</b>
 </div>

 <div class="tile">
  <small>PUT</small>
  <b id="puts" style="color:var(--red)">0</b>
 </div>

</section>

<section class="panel" id="engines">
 <div class="top">
  <b>🧠 ১০টি ENGINE VOTES</b>
  <small id="engineStatus">WAIT</small>
 </div>

 <div id="engineList" class="engines"></div>
</section>

<section class="panel" id="signals">

 <b>📡 লাইভ সিগন্যাল তালিকা</b>

 <div class="scroll">
  <table>
   <thead>
    <tr>
     <th>পেয়ার</th>
     <th>সিগন্যাল</th>
     <th>স্কোর</th>
     <th>সম্মতি</th>
     <th>এন্ট্রি</th>
    </tr>
   </thead>

   <tbody id="signalRows">
    <tr><td colspan="5">ডেটার অপেক্ষায়...</td></tr>
   </tbody>
  </table>
 </div>

</section>

<section class="panel" id="history">

 <b>🕘 সিগন্যাল ইতিহাস</b>

 <div class="scroll">
  <table>
   <thead>
    <tr>
     <th>সময়</th>
     <th>পেয়ার</th>
     <th>সিগন্যাল</th>
     <th>স্কোর</th>
    </tr>
   </thead>

   <tbody id="historyRows">
    <tr><td colspan="4">এখনো নতুন সিগন্যাল নেই</td></tr>
   </tbody>
  </table>
 </div>

 <div class="note">
  এটি শনাক্ত হওয়া সিগন্যালের ইতিহাস,
  যাচাইকৃত Win/Loss রেকর্ড নয়।
 </div>

</section>

<section class="panel">

 <b>🪙 সংযুক্ত OTC পেয়ার</b>
 <div id="pairList" class="pairs" style="margin-top:10px"></div>

</section>

<section class="panel">

 <b>⚙️ সার্ভার ও Telegram</b>

 <div class="note">
  শেষ স্ক্যান: <span id="lastScan">অপেক্ষায়</span>
 </div>

 <div class="note">
  মোট Scan: <span id="scanCount">0</span>
 </div>

 <div class="note">
  Scanner: <span id="scannerStatus">চালু</span>
 </div>

 <div class="note">
  Feed: <span id="feedInfo">অপেক্ষায়</span>
 </div>

 <div class="note">
  Telegram: <span id="telegramStatus">পরীক্ষা হয়নি</span>
 </div>

 <div id="error">কোনো ত্রুটি নেই</div>

</section>

<div class="note" style="text-align:center;padding:12px">
 শুধু তথ্য ও বিশ্লেষণ • কোনো Auto Trading নেই
</div>

</main>

<nav>
 <a href="#">⌂ Dashboard</a>
 <a href="#signals">⌁ Signals</a>
 <a href="#history">◷ History</a>
 <a href="#engines">⚙ Engines</a>
</nav>

<script>

const $ = id => document.getElementById(id);

const engineNames = {
 rule:'Rule Indicator',
 smart:'Smart Engine',
 ensemble:'Ensemble',
 pa:'Price Action',
 ai_sensor:'AI Sensor',
 ema_trend:'EMA Trend',
 rsi_momentum:'RSI Momentum',
 macd:'MACD',
 bollinger:'Bollinger Bands',
 support_resistance:'Support / Resistance'
};

function cell(row,value,cls){

 const td = document.createElement('td');

 td.textContent = value;

 if(cls) td.className = cls;

 row.appendChild(td);
}

function timer(n){

 n = Math.max(0,Number(n)||0);

 return n >= 60
  ? Math.floor(n/60)+'মি '+n%60+'সে'
  : n+'সে';
}

function direction(signal){

 $('upCard').className = 'direction-card';
 $('downCard').className = 'direction-card';

 if(signal === 'CALL'){
  $('upCard').classList.add('active-up');
 }
 else if(signal === 'PUT'){
  $('downCard').classList.add('active-down');
 }
 else{
  $('upCard').classList.add('active-wait');
  $('downCard').classList.add('active-wait');
 }
}

function renderEngines(votes){

 $('engineList').replaceChildren();

 let active = 0;

 for(const [key,label] of Object.entries(engineNames)){

  const v = (votes||{})[key] || {};

  const action = String(
   v.action || 'WAIT'
  ).toUpperCase();

  if(action === 'CALL' || action === 'PUT'){
   active++;
  }

  const box = document.createElement('div');
  box.className = 'engine';

  const name = document.createElement('b');
  name.textContent = label;

  const result = document.createElement('strong');
  result.textContent = action;

  result.className =
   ['CALL','PUT'].includes(action)
    ? action
    : 'WAIT';

  const score = document.createElement('small');

  score.textContent =
   Number(v.confidence||0).toFixed(1)+'%';

  box.append(name,result,score);

  $('engineList').appendChild(box);
 }

 $('engineStatus').textContent =
  active + '/10 Direction Votes';
}

function renderRows(id,rows,history=false){

 $(id).replaceChildren();

 if(!rows.length){

  const tr = document.createElement('tr');

  cell(
   tr,
   history
    ? 'এখনো নতুন সিগন্যাল নেই'
    : 'কোনো সিগন্যাল নেই'
  );

  $(id).appendChild(tr);

  return;
 }

 for(const s of rows.slice(0,history?12:35)){

  const tr = document.createElement('tr');

  if(history){

   cell(
    tr,
    new Date(s.time*1000).toLocaleTimeString('bn-BD')
   );

   cell(tr,s.pair);
   cell(tr,s.signal,s.signal);

   cell(
    tr,
    Number(s.score||0).toFixed(1)+'%'
   );

  }else{

   cell(tr,s.pair);
   cell(tr,s.signal,s.signal);

   cell(
    tr,
    Number(s.score||0).toFixed(1)+'%'
   );

   cell(
    tr,
    Number(s.agreement||0).toFixed(1)+'%'
   );

   cell(tr,timer(s.entry_in));
  }

  $(id).appendChild(tr);
 }
}

async function loadData(){

 try{

  const r = await fetch(
   '/api/state',
   {cache:'no-store'}
  );

  if(!r.ok){
   throw Error('HTTP '+r.status);
  }

  const d = await r.json();

  $('status').textContent =
   (d.connection==='CONNECTED'
    ? '● LIVE FEED CONNECTED'
    : d.connection==='ERROR'
    ? '● FEED ERROR'
    : '● CONNECTING')
   +' • '+(d.running?'SCANNER ON':'SCANNER OFF');

  $('status').className =
   'status '+
   (d.connection==='CONNECTED'
    ? 'connected'
    : d.connection==='ERROR'
    ? 'failed'
    : '');

  const fields = [
   ['pairs','pair_count'],
   ['candles','candles'],
   ['ticks','ticks'],
   ['scanned','scanned'],
   ['ready','ready'],
   ['waiting','waiting'],
   ['calls','call_count'],
   ['puts','put_count'],
   ['scanCount','scan_count']
  ];

  for(const [id,key] of fields){
   $(id).textContent = d[key] ?? 0;
  }

  $('scannerStatus').textContent =
   d.running
    ? (d.scan_busy?'Scan চলছে':'চালু')
    : 'বন্ধ';

  $('startBtn').disabled = !d.running
   ? false
   : false;

  $('lastScan').textContent =
   d.last_scan
    ? new Date(d.last_scan*1000).toLocaleString('bn-BD')
    : 'অপেক্ষায়';

  $('feedInfo').textContent =
   JSON.stringify(d.feed||{});

  $('telegramStatus').textContent =
   d.telegram_ready
    ? 'সেটআপ সম্পন্ন'
    : 'Environment Variables প্রয়োজন';

  $('error').textContent =
   d.error || 'কোনো ত্রুটি নেই';

  $('pairList').replaceChildren();

  (d.pairs||[]).forEach(p=>{

   const x = document.createElement('span');

   x.className = 'chip';
   x.textContent = p;

   $('pairList').appendChild(x);
  });

  renderRows(
   'signalRows',
   d.signals||[]
  );

  renderRows(
   'historyRows',
   d.history||[],
   true
  );

  const s = (d.signals||[]).find(
   x=>x.signal==='CALL'||x.signal==='PUT'
  );

  if(s){

   $('heroPair').textContent = s.pair;

   $('heroSignal').textContent =
    s.signal==='CALL'
     ? 'CALL • UP'
     : 'PUT • DOWN';

   $('heroSignal').className =
    'signal '+s.signal;

   direction(s.signal);

   $('score').textContent =
    Number(s.score||0).toFixed(1)+'%';

   $('agreement').textContent =
    Number(s.agreement||0).toFixed(1)+'%';

   $('entry').textContent =
    timer(s.entry_in);

   renderEngines(s.votes||{});

  }else{

   $('heroPair').textContent =
    'সিগন্যালের অপেক্ষায়';

   $('heroSignal').textContent = 'WAIT';

   $('heroSignal').className = 'signal WAIT';

   direction('WAIT');

   $('score').textContent = '—';
   $('agreement').textContent = '—';
   $('entry').textContent = '—';

   renderEngines(d.engine_votes||{});
  }

 }catch(e){

  $('status').textContent =
   'DASHBOARD CONNECTION ERROR';

  $('status').className = 'status failed';

  $('error').textContent = String(e);
 }
}

async function control(action){

 try{

  const button = $('startBtn');

  if(action === 'start'){
   button.disabled = true;
   button.textContent = '⏳ SCAN REQUESTED';
  }

  const r = await fetch(
   '/api/'+action,
   {method:'POST'}
  );

  const d = await r.json();

  if(!r.ok){
   throw Error(d.error||'HTTP '+r.status);
  }

  if(action === 'start'){
   $('error').textContent =
    'নতুন Scan-এর অনুরোধ পাঠানো হয়েছে।';
  }

  await loadData();

 }catch(e){

  $('error').textContent = String(e);

 }finally{

  $('startBtn').disabled = false;
  $('startBtn').textContent = '▶ START SCAN';
 }
}

async function telegramTest(){

 try{

  const r = await fetch(
   '/api/telegram-test',
   {method:'POST'}
  );

  const d = await r.json();

  if(!r.ok || !d.ok){
   throw Error(d.error||'Telegram test failed');
  }

  $('telegramStatus').textContent =
   'Test message পাঠানো হয়েছে';

 }catch(e){

  $('error').textContent =
   'Telegram test ব্যর্থ: '+String(e);
 }
}

loadData();

setInterval(loadData,2000);

</script>
</body>
</html>'''


# =========================================================
# HTTP SERVER
# =========================================================

class Handler(BaseHTTPRequestHandler):

    def send_data(
        self,
        data,
        content_type="application/json; charset=utf-8",
        status=200
    ):

        body = (
            data.encode("utf-8")
            if isinstance(data,str)
            else json.dumps(
                data,
                ensure_ascii=False
            ).encode("utf-8")
        )

        self.send_response(status)

        self.send_header(
            "Content-Type",
            content_type
        )

        self.send_header(
            "Cache-Control",
            "no-store"
        )

        self.send_header(
            "Content-Length",
            str(len(body))
        )

        self.end_headers()

        self.wfile.write(body)

    def do_GET(self):

        path = urlparse(self.path).path

        if path in ("/","/index.html"):

            return self.send_data(
                HTML,
                "text/html; charset=utf-8"
            )

        if path == "/api/state":
            return self.send_data(app.state())

        if path == "/health":

            return self.send_data({
                "ok":True,
                "service":"quotex-10-engine-dashboard"
            })

        self.send_error(404)

    def do_POST(self):

        path = urlparse(self.path).path

        if path == "/api/start":

            with app.lock:
                app.running = True

            # Request a new scan immediately.
            # The scanner thread will process it after
            # any currently running scan completes.
            app.scan_requested.set()

            return self.send_data({
                "ok":True,
                "running":True,
                "message":"Immediate scan requested"
            })

        if path == "/api/stop":

            with app.lock:
                app.running = False

            app.scan_requested.clear()

            return self.send_data({
                "ok":True,
                "running":False
            })

        if path == "/api/telegram-test":

            if not telegram_ready():

                return self.send_data({
                    "ok":False,
                    "error":(
                        "Render Environment Variables-এ "
                        "ENABLE_TELEGRAM=true, "
                        "TELEGRAM_BOT_TOKEN এবং "
                        "TELEGRAM_CHAT_ID সেট করো।"
                    )
                },status=400)

            try:
                ok = send_test()
            except Exception as exc:
                return self.send_data({
                    "ok":False,
                    "error":str(exc)
                },status=502)

            return self.send_data(
                {"ok":bool(ok)},
                status=200 if ok else 502
            )

        self.send_error(404)

    def log_message(self,fmt,*args):

        print(
            "[HTTP]",
            fmt % args,
            flush=True
        )


# =========================================================
# START SERVER
# =========================================================

def main():

    threading.Thread(
        target=app.scan_loop,
        daemon=True,
        name="scanner"
    ).start()

    threading.Thread(
        target=app.feed_loop,
        daemon=True,
        name="market-feed"
    ).start()

    server = ThreadingHTTPServer(
        (HOST,PORT),
        Handler
    )

    print(
        f"QUOTEX ULTRA AI running on {HOST}:{PORT}",
        flush=True
    )

    try:

        server.serve_forever()

    finally:

        with app.lock:
            feed = app.feed

        if feed is not None:

            try:
                feed.close()
            except Exception:
                pass

        app.store.close()


if __name__ == "__main__":
    main()