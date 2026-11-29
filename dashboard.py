#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Quotex OTC AI Signal Dashboard
Premium mobile dashboard + Python scanner backend.
Informational signals only; this app does not place trades.
Live feed is configured for M1 (60 seconds).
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

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

PAIRS = [
    "ATOUSD_otc", "AUDCAD_otc", "AUDCHF_otc", "AUDJPY_otc",
    "AUDNZD_otc", "AUDUSD_otc", "AVAUSD_otc", "AXSUSD_otc",
    "BCHUSD_otc", "BNBUSD_otc", "BRLUSD_otc", "BTCUSD_otc",
    "CADCHF_otc", "CADJPY_otc", "CHFJPY_otc", "DASUSD_otc",
    "DOTUSD_otc", "ETCUSD_otc", "ETHUSD_otc", "EURAUD_otc",
    "EURCAD_otc", "EURCHF_otc", "EURGBP_otc", "EURJPY_otc",
    "EURNZD_otc", "EURUSD_otc", "GBPAUD_otc", "GBPCAD_otc",
    "GBPCHF_otc", "GBPJPY_otc", "GBPNZD_otc", "GBPUSD_otc",
    "LINUSD_otc", "LTCUSD_otc", "NZDCAD_otc", "NZDCHF_otc",
    "NZDJPY_otc", "NZDUSD_otc", "SOLUSD_otc", "TONUSD_otc",
]


def percent(value):
    try:
        n = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    if 0 <= n <= 1:
        n *= 100
    return round(max(0.0, min(100.0, n)), 1)


class ScannerApp:
    def __init__(self):
        db_path = os.environ.get("CANDLE_DB", "data/candles.db")
        self.store = CandleStore(db_path)
        self.feed = None
        self.feed_assets = []
        self.running = True
        self.report = {}
        self.last_scan = None
        self.last_error = ""
        self.history = deque(maxlen=100)
        self.seen_signals = set()
        self.lock = threading.RLock()

    def start_feed(self):
        """Discover available OTC instruments instead of relying on a fixed symbol list."""
        try:
            print("FEED CONNECTING | discovering OTC instruments...", flush=True)
            candidate = MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=self.store,
                wait_instruments=20,
                verbose=False,
            )
            assets = list(getattr(candidate, "assets", []) or [])
            if not assets:
                candidate.close()
                raise RuntimeError("Feed connected but returned zero OTC instruments")

            with self.lock:
                old_feed = self.feed
                self.feed = candidate
                self.feed_assets = assets
                self.last_error = ""

            if old_feed is not None:
                try:
                    old_feed.close()
                except Exception:
                    pass

            print(
                "FEED READY | discovered instruments:",
                len(getattr(candidate, "instruments", {}) or {}),
                "| OTC subscribed:", len(assets),
                "| periods:", [PERIOD],
                flush=True,
            )
            return True
        except Exception:
            detail = traceback.format_exc()
            with self.lock:
                self.last_error = detail
                self.feed = None
                self.feed_assets = []
            print("FEED CONNECT FAILED:\n" + detail, flush=True)
            return False

    def feed_loop(self):
        """Retry the market feed periodically if startup or network connection fails."""
        while True:
            with self.lock:
                current = self.feed
            healthy = False
            if current is not None:
                try:
                    status = current.status() or {}
                    qx = getattr(current, "qx", None)
                    healthy = bool(
                        status.get("connected")
                        and getattr(qx, "connected", False)
                    )
                except Exception:
                    healthy = False
            if not healthy:
                self.start_feed()
            time.sleep(30)

    def _scan_once(self):
        report = scan_all(
            self.store,
            periods=[PERIOD],
            engine="hybrid",
            top=200,
            include_neutral=True,
        )
        if not isinstance(report, dict):
            raise TypeError("scan_all() returned a non-dictionary result")

        now = time.time()
        fresh = []
        for row in report.get("signals") or []:
            if not isinstance(row, dict):
                continue
            action = str(row.get("action") or "NEUTRAL").upper()
            asset = str(row.get("asset") or row.get("symbol") or "?")
            period = int(row.get("period") or PERIOD)
            if action in ("CALL", "PUT"):
                key = (asset, period, action, int(row.get("entry_at") or 0))
                if key not in self.seen_signals:
                    self.seen_signals.add(key)
                    fresh.append({
                        "time": now,
                        "pair": asset,
                        "signal": action,
                        "score": percent(row.get("confidence")),
                        "agreement": percent((row.get("values") or {}).get("agreement")),
                        "status": "পর্যবেক্ষণে",
                    })

        with self.lock:
            self.report = report
            self.last_scan = now
            self.history.extendleft(reversed(fresh))
            self.last_error = str(report.get("error") or "")
            if not self.last_error and report.get("errors"):
                self.last_error = "\n".join(map(str, report["errors"][:5]))

    def scan_loop(self):
        while True:
            if self.running:
                try:
                    self._scan_once()
                except Exception:
                    with self.lock:
                        self.last_error = traceback.format_exc()
                    print(self.last_error, flush=True)
            time.sleep(SCAN_INTERVAL)

    def state(self):
        with self.lock:
            report = dict(self.report)
            history = list(self.history)
            last_scan = self.last_scan
            error = self.last_error
            running = self.running

        feed_status = {}
        if self.feed is not None:
            try:
                feed_status = self.feed.status() or {}
                qx = getattr(self.feed, "qx", None)
                feed_status["connected"] = bool(
                    feed_status.get("connected")
                    and getattr(qx, "connected", False)
                )
            except Exception as exc:
                error = (error + "\n" + repr(exc)).strip()

        rows = report.get("signals") or []
        signals = []
        total_call = total_put = 0
        sensor_call = sensor_put = 0

        for row in rows:
            if not isinstance(row, dict):
                continue
            values = row.get("values") or {}
            votes = values.get("engine_votes") or {}
            action = str(row.get("action") or "NEUTRAL").upper()
            if action == "CALL":
                total_call += 1
            elif action == "PUT":
                total_put += 1

            sensor = votes.get("ai_sensor") or values.get("ai_sensor") or {}
            sensor_action = str(sensor.get("action") or "WAIT").upper()
            if sensor_action == "CALL":
                sensor_call += 1
            elif sensor_action == "PUT":
                sensor_put += 1

            signals.append({
                "pair": str(row.get("asset") or row.get("symbol") or "?"),
                "signal": action if action in ("CALL", "PUT") else "WAIT",
                "score": percent(row.get("confidence")),
                "agreement": percent(values.get("agreement")),
                "entry_in": int(row.get("entry_in") or 0),
                "expires_in": int(row.get("expires_in") or 0),
                "note": str(row.get("note") or ""),
                "votes": votes,
            })

        connected = bool(feed_status.get("connected"))
        connection = "CONNECTED" if connected else ("ERROR" if error else "STARTING")
        engine_votes = signals[0].get("votes", {}) if signals else {}

        return {
            "running": running,
            "connection": connection,
            "timeframe": "M1",
            "pairs": self.feed_assets or PAIRS,
            "pair_count": len(self.feed_assets or PAIRS),
            "candles": self.store.total,
            "ticks": self.store.tick_total,
            "scanned": int(report.get("scanned") or 0),
            "ready": int(report.get("ready") or 0),
            "waiting": int(report.get("waiting") or 0),
            "signal_count": int(report.get("signal_count") or 0),
            "call_count": total_call,
            "put_count": total_put,
            "sensor_call": sensor_call,
            "sensor_put": sensor_put,
            "engine_votes": engine_votes,
            "last_scan": last_scan,
            "message": str(report.get("message") or "ক্যান্ডেল ডেটার অপেক্ষায়"),
            "signals": signals,
            "history": history,
            "feed": feed_status,
            "error": error[-3000:],
        }


app = ScannerApp()

HTML = r"""<!doctype html>
<html lang="bn">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<meta name="theme-color" content="#080b16">
<title>OTC AI Signal Center</title>
<style>
:root{--bg:#080b16;--panel:#11182a;--line:#263653;--cyan:#42e8ff;--green:#20f5ad;--red:#ff5577;--gold:#ffc967;--purple:#a78bfa;--muted:#91a2bd}
*{box-sizing:border-box}
body{margin:0;padding:14px 13px 95px;color:#edf5ff;background:radial-gradient(ellipse at 15% 0%,#202b55 0%,transparent 42%),linear-gradient(145deg,#080b16,#0c1425 65%,#11152b);font-family:system-ui,-apple-system,Arial,sans-serif}
header{text-align:center;padding:17px 3px 20px}
.brand{font-size:23px;font-weight:1000;letter-spacing:1px;background:linear-gradient(90deg,#42e8ff,#a78bfa,#42e8ff);background-clip:text;color:transparent}
.sub{font-size:10px;color:var(--muted);letter-spacing:2px;margin-top:6px}
.status{display:inline-flex;align-items:center;gap:8px;margin-top:14px;padding:8px 15px;border:1px solid #344666;border-radius:30px;background:#111d32;font-size:11px;font-weight:800}
.dot{width:8px;height:8px;border-radius:50%;background:var(--gold)}
.connected{color:var(--green)}.connected .dot{background:var(--green);box-shadow:0 0 12px var(--green)}
.failed{color:var(--red)}.failed .dot{background:var(--red)}
.toolbar{display:flex;gap:8px;margin:10px 0 14px}
button{font:inherit;cursor:pointer;border:0}
.toolbar button{flex:1;padding:13px 7px;border-radius:13px;font-weight:900;background:linear-gradient(135deg,#42e8ff,#647bff);color:#07101d;box-shadow:0 5px 18px #42e8ff20}
.toolbar button.stop{background:linear-gradient(135deg,#ff5577,#bd2856);color:white}
.toolbar button.ghost{background:#17233b;color:#dceaff;border:1px solid #344666}
.toolbar button:active,.star-btn:active{transform:scale(.96)}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.tile,.panel{background:linear-gradient(145deg,#18243b,#101829);border:1px solid #2a3b59;border-radius:19px;padding:15px;box-shadow:0 9px 28px #0003}
.tile{position:relative;overflow:hidden}
.tile:after{content:"";position:absolute;width:65px;height:65px;right:-25px;top:-25px;border-radius:50%;background:#42e8ff0b}
.tile small{display:block;color:var(--muted);font-size:10px}
.value{font-size:25px;font-weight:950;margin-top:7px}
.cyan{color:var(--cyan)}.green{color:var(--green)}.red{color:var(--red)}.gold{color:var(--gold)}.muted{color:var(--muted)}
.panel{margin-top:12px}
.panel-title{font-size:14px;font-weight:900;margin:0 0 13px;display:flex;align-items:center;justify-content:space-between}
.hero{position:relative;overflow:hidden;border:1px solid #6552a5;background:radial-gradient(circle at 100% 0%,#49316c55,transparent 45%),linear-gradient(135deg,#1c2542,#121b31 65%,#172b40);padding:18px;border-radius:22px}
.hero-top{display:flex;justify-content:space-between;align-items:center;gap:8px}
.hero-pair{font-size:18px;font-weight:950;overflow-wrap:anywhere}
.hero-actions{display:flex;align-items:center;gap:9px}
.star-btn{flex:0 0 43px;width:43px;height:43px;padding:0;display:grid;place-items:center;border-radius:50%;background:#263552;border:1px solid #63789d;color:#aabbd4;font-size:23px;box-shadow:0 4px 15px #0004}
.star-btn.active{color:#ffd45c;background:#55421c;border-color:#ffcf58;box-shadow:0 0 16px #ffcf5840}
.signal-pill{font-size:17px;font-weight:1000;padding:10px 15px;border-radius:30px;background:#25354c}
.signal-pill.call{background:#073e35;color:var(--green);border:1px solid #087d69}
.signal-pill.put{background:#4b1426;color:var(--red);border:1px solid #9c2446}
.signal-pill.wait{color:var(--gold)}
.hero-meta{display:grid;grid-template-columns:repeat(3,1fr);gap:9px;margin-top:19px}
.meta{background:#ffffff08;border:1px solid #ffffff13;border-radius:13px;padding:10px 8px;min-width:0}
.meta small{display:block;color:var(--muted);font-size:9px}
.meta strong{display:block;font-size:17px;margin-top:6px}
.bar{height:7px;background:#293956;border-radius:20px;overflow:hidden;margin-top:9px}
.bar span{display:block;height:100%;width:0%;background:linear-gradient(90deg,#42e8ff,#a78bfa);border-radius:20px;transition:width .4s}
.engines{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:6px}
.engine{text-align:center;background:#0c1628;border:1px solid #293b59;border-radius:15px;padding:10px 3px;min-width:0}
.engine b{font-size:9px;display:block;overflow-wrap:anywhere}
.engine strong{display:block;font-size:10px;margin-top:8px}
.engine .vote{font-size:9px;margin-top:5px;color:var(--muted)}
.table-wrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;min-width:450px;font-size:11px}
th,td{padding:11px 7px;text-align:left;border-bottom:1px solid #263653;white-space:nowrap}
th{color:var(--muted)}
.pair-list{display:flex;flex-wrap:wrap;gap:7px}
.pair{font-size:10px;padding:7px 10px;background:#101d32;border:1px solid #2a3d5c;border-radius:20px;color:#c5d5eb}
.note{font-size:10px;line-height:1.6;color:var(--muted);margin-top:11px}
#error{font-size:10px;white-space:pre-wrap;overflow-wrap:anywhere;color:#ff8296}
.bottom{position:fixed;bottom:0;left:0;right:0;z-index:5;background:#0b1426ed;backdrop-filter:blur(16px);border-top:1px solid #293b59;display:grid;grid-template-columns:repeat(4,1fr);padding:9px 4px calc(9px + env(safe-area-inset-bottom))}
.bottom a{text-align:center;color:#9fb4d0;text-decoration:none;font-size:10px;padding:5px}
.bottom a span{display:block;font-size:19px;margin-bottom:3px}
.bottom a.active{color:var(--cyan)}
@media(min-width:720px){body{max-width:1050px;margin:auto}.grid{grid-template-columns:repeat(4,1fr)}.value{font-size:28px}}
@media(max-width:360px){.hero-meta{gap:5px}.meta{padding:9px 5px}.meta strong{font-size:14px}.brand{font-size:20px}.signal-pill{font-size:14px;padding:9px 11px}}
</style>
</head>
<body>
<header>
 <div class="brand">OTC AI SIGNAL CENTER</div>
 <div class="sub">5 ENGINE HYBRID • LIVE OTC • M1</div>
 <div id="status" class="status"><i class="dot"></i><span>সংযোগ হচ্ছে...</span></div>
</header>

<div class="toolbar">
 <button onclick="control('start')">▶ চালু</button>
 <button class="stop" onclick="control('stop')">■ বন্ধ</button>
 <button class="ghost" onclick="loadData()">↻ রিফ্রেশ</button>
</div>

<section class="panel hero">
 <div class="hero-top">
  <div><div class="muted" style="font-size:10px">সর্বশেষ হাইব্রিড সিগন্যাল</div><div class="hero-pair" id="heroPair">সিগন্যালের অপেক্ষায়</div></div>
  <div class="hero-actions">
   <button id="starBtn" class="star-btn" onclick="toggleFavorite()" title="Favorite" aria-label="Favorite">☆</button>
   <div id="heroSignal" class="signal-pill wait">WAIT</div>
  </div>
 </div>
 <div class="hero-meta">
  <div class="meta"><small>স্কোর</small><strong id="heroScore">—</strong><div class="bar"><span id="scoreBar"></span></div></div>
  <div class="meta"><small>ইঞ্জিন সম্মতি</small><strong id="heroAgreement">—</strong></div>
  <div class="meta"><small>এন্ট্রি কাউন্টডাউন</small><strong id="heroCountdown">—</strong></div>
 </div>
 <div class="note">টাইমফ্রেম: M1 • মেয়াদ: ১টি ক্যান্ডেল। স্কোর জয়ের সম্ভাবনা নয়।</div>
</section>

<section class="grid">
 <div class="tile"><small>কনফিগার করা OTC পেয়ার</small><div class="value cyan" id="pairs">0</div></div>
 <div class="tile"><small>সেভ হওয়া ক্যান্ডেল</small><div class="value" id="candles">0</div></div>
 <div class="tile"><small>সেভ হওয়া টিক</small><div class="value" id="ticks">0</div></div>
 <div class="tile"><small>মোট CALL / PUT</small><div class="value cyan" id="signalsCount">0</div></div>
 <div class="tile"><small>স্ক্যান করা পেয়ার</small><div class="value" id="scanned">0</div></div>
 <div class="tile"><small>রেডি পেয়ার</small><div class="value green" id="ready">0</div></div>
 <div class="tile"><small>অপেক্ষমাণ পেয়ার</small><div class="value gold" id="waiting">0</div></div>
 <div class="tile"><small>CALL বনাম PUT</small><div class="value" id="callPut">0 / 0</div></div>
</section>

<section class="panel" id="enginePanel">
 <div class="panel-title"><span>🧠 AI ইঞ্জিন ভোট</span><span class="muted">৫টি ইঞ্জিন</span></div>
 <div class="engines" id="engines"></div>
 <div class="note">প্রতিটি পেয়ার ও ক্যান্ডেল ডেটা অনুযায়ী ভোট পরিবর্তিত হয়।</div>
</section>

<section class="panel" id="signalsPanel">
 <div class="panel-title"><span>📡 লাইভ সিগন্যাল</span><span class="muted">M1</span></div>
 <div class="table-wrap"><table>
 <thead><tr><th>পেয়ার</th><th>সিগন্যাল</th><th>স্কোর</th><th>সম্মতি</th><th>এন্ট্রি</th></tr></thead>
 <tbody id="signalRows"><tr><td colspan="5">ক্যান্ডেল ডেটার অপেক্ষায়...</td></tr></tbody>
 </table></div>
</section>

<section class="panel" id="historyPanel">
 <div class="panel-title"><span>🕘 সিগন্যাল হিস্ট্রি</span><span class="muted">সর্বশেষ ১০টি</span></div>
 <div class="table-wrap"><table>
 <thead><tr><th>সময়</th><th>পেয়ার</th><th>সিগন্যাল</th><th>স্কোর</th><th>অবস্থা</th></tr></thead>
 <tbody id="historyRows"><tr><td colspan="5">এখনো কোনো নতুন সিগন্যাল নেই</td></tr></tbody>
 </table></div>
 <div class="note">ইতিহাস সার্ভার চালু থাকা অবস্থায় মেমোরিতে থাকে; এটি ব্রোকারের যাচাইকৃত Win/Loss ফলাফল নয়।</div>
</section>

<section class="panel">
 <div class="panel-title">🪙 কনফিগার করা পেয়ার</div>
 <div id="pairList" class="pair-list"></div>
</section>

<section class="panel">
 <div class="panel-title">⚙️ সার্ভার তথ্য</div>
 <div class="muted" style="font-size:11px">সর্বশেষ স্ক্যান: <span id="lastScan">অপেক্ষায়...</span></div>
 <div class="muted" style="font-size:11px;margin-top:6px">ফিড: <span id="feedInfo">সংযোগ হচ্ছে...</span></div>
 <div id="error" style="margin-top:10px">কোনো ত্রুটি নেই</div>
</section>

<div class="note" style="text-align:center;padding:12px 4px">শুধু বিশ্লেষণ ও তথ্যের জন্য • অটো ট্রেডিং নেই • কোনো সিগন্যাল নিশ্চিত লাভের নিশ্চয়তা দেয় না।</div>

<nav class="bottom">
 <a class="active" href="#"><span>⌂</span>ড্যাশবোর্ড</a>
 <a href="#signalsPanel"><span>⌁</span>সিগন্যাল</a>
 <a href="#historyPanel"><span>◷</span>ইতিহাস</a>
 <a href="#enginePanel"><span>⚙</span>AI ইঞ্জিন</a>
</nav>

<script>
const $=id=>document.getElementById(id);
let favoritePairs=[];
let currentHeroPair='';

try{
 const saved=JSON.parse(localStorage.getItem('otc_favorites')||'[]');
 if(Array.isArray(saved)) favoritePairs=saved;
}catch(e){favoritePairs=[];}

function toggleFavorite(){
 if(!currentHeroPair) return;
 const index=favoritePairs.indexOf(currentHeroPair);
 if(index>=0) favoritePairs.splice(index,1);
 else favoritePairs.push(currentHeroPair);
 try{localStorage.setItem('otc_favorites',JSON.stringify(favoritePairs));}catch(e){}
 updateStar();
}
function updateStar(){
 const btn=$('starBtn');
 const active=!!currentHeroPair&&favoritePairs.includes(currentHeroPair);
 btn.classList.toggle('active',active);
 btn.textContent=active?'★':'☆';
 btn.setAttribute('aria-pressed',active?'true':'false');
}
function cell(tr,text,cls){
 const td=document.createElement('td');td.textContent=text;if(cls)td.className=cls;tr.appendChild(td);
}
function fmtCountdown(n){
 n=Math.max(0,Number(n)||0);
 return n>=60?Math.floor(n/60)+'মি '+(n%60)+'সে':n+'সে';
}
function voteClass(a){return a==='CALL'?'green':a==='PUT'?'red':a==='ERROR'?'red':'gold';}
function renderEngines(votes){
 const names={rule:'ইন্ডিকেটর',smart:'স্মার্ট',ensemble:'এনসেম্বল',pa:'প্রাইস অ্যাকশন',ai_sensor:'AI সেন্সর'};
 $('engines').replaceChildren();
 Object.entries(names).forEach(([key,label])=>{
  const v=(votes||{})[key]||{action:'WAIT',confidence:0};
  const action=String(v.action||'WAIT').toUpperCase();
  const box=document.createElement('div');box.className='engine';
  const b=document.createElement('b');b.textContent=label;
  const strong=document.createElement('strong');strong.className=voteClass(action);strong.textContent=action;
  const small=document.createElement('div');small.className='vote';small.textContent=(Number(v.confidence||0)).toFixed(0)+'%';
  box.append(b,strong,small);$('engines').appendChild(box);
 });
}
function renderTable(rows){
 $('signalRows').replaceChildren();
 if(!rows.length){
  const tr=document.createElement('tr');cell(tr,'এখনো কোনো সিগন্যাল নেই। পর্যাপ্ত ক্যান্ডেলের অপেক্ষায়।');
  $('signalRows').appendChild(tr);return;
 }
 rows.slice(0,30).forEach(s=>{
  const tr=document.createElement('tr');cell(tr,s.pair||'?');
  const sig=s.signal||'WAIT';cell(tr,sig,sig==='CALL'?'green':sig==='PUT'?'red':'gold');
  cell(tr,Number(s.score||0).toFixed(1)+'%');cell(tr,Number(s.agreement||0).toFixed(1)+'%');
  cell(tr,fmtCountdown(s.entry_in));$('signalRows').appendChild(tr);
 });
}
function renderHistory(rows){
 $('historyRows').replaceChildren();
 if(!rows.length){
  const tr=document.createElement('tr');cell(tr,'নতুন সিগন্যাল এলে এখানে দেখা যাবে।');
  $('historyRows').appendChild(tr);return;
 }
 rows.slice(0,10).forEach(s=>{
  const tr=document.createElement('tr');cell(tr,new Date(s.time*1000).toLocaleTimeString('bn-BD'));
  cell(tr,s.pair);cell(tr,s.signal,s.signal==='CALL'?'green':'red');
  cell(tr,Number(s.score||0).toFixed(1)+'%');cell(tr,s.status||'পর্যবেক্ষণে');
  $('historyRows').appendChild(tr);
 });
}
async function loadData(){
 try{
  const r=await fetch('/api/state',{cache:'no-store'});
  if(!r.ok)throw Error('HTTP '+r.status);
  const d=await r.json();
  const st=$('status');
  st.className='status '+(d.connection==='CONNECTED'?'connected':d.connection==='ERROR'?'failed':'');
  st.querySelector('span').textContent=(d.connection==='CONNECTED'?'লাইভ ফিড সংযুক্ত':d.connection==='ERROR'?'ফিডে সমস্যা':'সংযোগ হচ্ছে')+' • '+(d.running?'স্ক্যান চালু':'স্ক্যান বন্ধ');

  ['pairs','candles','ticks','scanned','ready','waiting'].forEach(k=>$(k).textContent=d[k]??0);
  $('signalsCount').textContent=(d.call_count||0)+(d.put_count||0);
  $('callPut').textContent=(d.call_count||0)+' / '+(d.put_count||0);
  $('lastScan').textContent=d.last_scan?new Date(d.last_scan*1000).toLocaleString('bn-BD'):'অপেক্ষায়...';
  $('feedInfo').textContent=d.feed?.connected?'সংযুক্ত':'সংযোগের অপেক্ষায়';
  $('error').textContent=d.error||'কোনো ত্রুটি নেই';

  $('pairList').replaceChildren();
  (d.pairs||[]).forEach(p=>{
   const x=document.createElement('span');x.className='pair';x.textContent=p;
   $('pairList').appendChild(x);
  });

  renderTable(d.signals||[]);
  renderHistory(d.history||[]);

  const active=(d.signals||[]).find(s=>s.signal==='CALL'||s.signal==='PUT');
  if(active){
   currentHeroPair=active.pair||'';
   $('heroPair').textContent=currentHeroPair;
   $('heroSignal').textContent=active.signal;
   $('heroSignal').className='signal-pill '+active.signal.toLowerCase();
   $('heroScore').textContent=Number(active.score||0).toFixed(1)+'%';
   $('heroAgreement').textContent=Number(active.agreement||0).toFixed(1)+'%';
   $('heroCountdown').textContent=fmtCountdown(active.entry_in);
   $('scoreBar').style.width=Math.min(100,Number(active.score||0))+'%';
   renderEngines(active.votes||d.engine_votes||{});
  }else{
   currentHeroPair='';
   $('heroPair').textContent='সিগন্যালের অপেক্ষায়';
   $('heroSignal').textContent='WAIT';
   $('heroSignal').className='signal-pill wait';
   $('heroScore').textContent='—';
   $('heroAgreement').textContent='—';
   $('heroCountdown').textContent='—';
   $('scoreBar').style.width='0%';
   renderEngines(d.engine_votes||{});
  }
  updateStar();
 }catch(e){
  $('status').className='status failed';
  $('status').querySelector('span').textContent='ড্যাশবোর্ড সংযোগ সমস্যা';
  $('error').textContent=String(e);
 }
}
async function control(action){
 try{
  const r=await fetch('/api/'+action,{method:'POST'});
  if(!r.ok)throw Error('HTTP '+r.status);
  await loadData();
 }catch(e){$('error').textContent=String(e);}
}
loadData();
setInterval(loadData,3000);
</script>
</body>
</html>"""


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
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            return self.send_data(HTML, "text/html; charset=utf-8")
        if path == "/api/state":
            return self.send_data(app.state())
        if path == "/health":
            return self.send_data({"ok": True, "service": "otc-ai-dashboard"})
        self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/start":
            with app.lock:
                app.running = True
            return self.send_data({"ok": True})
        if path == "/api/stop":
            with app.lock:
                app.running = False
            return self.send_data({"ok": True})
        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


def main():
    # Serve the dashboard immediately; the market feed connects/retries in background.
    threading.Thread(target=app.scan_loop, daemon=True, name="scanner").start()
    threading.Thread(target=app.feed_loop, daemon=True, name="market-feed").start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"OTC AI Dashboard running on {HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    finally:
        if app.feed is not None:
            try:
                app.feed.close()
            except Exception:
                pass
        app.store.close()


if __name__ == "__main__":
    main()