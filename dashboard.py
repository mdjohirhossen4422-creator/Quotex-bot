#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX 100 AI ULTRA / QX QUANT
Immediate M1 OTC signal dashboard.
Signal-only. No broker login automation. No auto trading.
"""

from __future__ import annotations

import json
import os
import threading
import time
import traceback
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from candle_store import CandleStore, MultiFeed
from scan import scan_all, analyze_pair

PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")
SCAN_INTERVAL = max(2, int(os.environ.get("SCAN_INTERVAL", "5")))
FEED_RETRY = max(5, int(os.environ.get("FEED_RETRY", "15")))


class Scanner:
    def __init__(self):
        self.store = CandleStore(DB_PATH)
        self.feed = None
        self.feed_started = False
        self.assets = []
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.worker = None
        self.running = False
        self.busy = False
        self.latest = {}
        self.history = deque(maxlen=150)
        self.last_scan = 0
        self.error = ""
        self.message = "Ready. Press START to begin M1 analysis."
        self.connection = "DISCONNECTED"
        self.started_at = 0

    def start_feed(self):
        with self.lock:
            if self.feed is not None:
                try:
                    st = self.feed.status()
                    if st.get("connected"):
                        self.connection = "CONNECTED"
                        self.assets = list(getattr(self.feed, "assets", []) or self.assets)
                        return
                except Exception:
                    pass
                try:
                    self.feed.close()
                except Exception:
                    pass
                self.feed = None
            self.connection = "CONNECTING"
            try:
                self.feed = MultiFeed(
                    assets=None,
                    periods=[PERIOD],
                    store=self.store,
                    wait_instruments=75,
                    verbose=False,
                )
                self.feed_started = True
                self.assets = list(getattr(self.feed, "assets", []) or [])
                try:
                    st = self.feed.status()
                    self.connection = "CONNECTED" if st.get("connected") else "RECONNECTING"
                except Exception:
                    self.connection = "CONNECTED"
                self.error = ""
                self.message = "Live feed started. Immediate scan is active."
            except Exception as exc:
                self.feed = None
                self.connection = "ERROR"
                self.error = repr(exc)
                self.message = "Feed connection failed; retrying."
                traceback.print_exc()

    def start(self):
        with self.lock:
            if self.running:
                return
            self.running = True
            self.stop_event.clear()
            self.started_at = time.time()
            self.message = "START pressed — scanning immediately."
            self.worker = threading.Thread(target=self._loop, daemon=True, name="qx-scanner")
            self.worker.start()
        # Immediate scan is executed by worker without waiting for first interval.

    def stop(self):
        self.stop_event.set()
        with self.lock:
            self.running = False
            self.message = "Scanner stopped. Feed may remain connected."
        return self.state()

    def scan_now(self):
        with self.lock:
            if self.busy:
                return self.latest
            self.busy = True
        try:
            if self.feed is None:
                self.start_feed()
            assets = list(self.assets)
            if not assets:
                try:
                    assets = list(self.store.get_assets() or [])
                except Exception:
                    assets = []
            report = scan_all(
                assets=assets,
                feed=self.store,
                engine="hybrid",
                top=300,
                include_neutral=True,
                period=PERIOD,
            )
            feed_status = {}
            if self.feed is not None:
                try:
                    feed_status = self.feed.status()
                except Exception:
                    pass
            with self.lock:
                self.latest = {
                    "running": self.running,
                    "busy": False,
                    "connection": self.connection,
                    "timeframe": "M1",
                    "engine": "30+70 ADAPTIVE CONSENSUS",
                    "sensor_count": 100,
                    "scanner_count": 30,
                    "confirmation_count": 70,
                    "pairs": len(assets),
                    "assets": assets,
                    "ticks": feed_status.get("ticks", getattr(self.store, "tick_total", 0)),
                    "candles": feed_status.get("database_candles", getattr(self.store, "total", 0)),
                    "signals": report.get("signals", []),
                    "previews": report.get("previews", []),
                    "results": report.get("results", []),
                    "signal_count": len(report.get("signals", [])),
                    "preview_count": len(report.get("previews", [])),
                    "scan_meta": report.get("scan_meta", {}),
                    "feed_status": feed_status,
                    "last_scan": int(time.time()),
                    "error": self.error,
                    "message": "Immediate scan complete. PREVIEW is preliminary; CONFIRMED requires more history.",
                }
                self.last_scan = time.time()
                self.history.appendleft({
                    "time": int(self.last_scan),
                    "signals": len(report.get("signals", [])),
                    "previews": len(report.get("previews", [])),
                    "waiting": report.get("scan_meta", {}).get("waiting", 0),
                })
                return self.latest
        except Exception as exc:
            self.error = repr(exc)
            traceback.print_exc()
            with self.lock:
                self.latest = {
                    **self.latest,
                    "running": self.running,
                    "busy": False,
                    "connection": self.connection,
                    "timeframe": "M1",
                    "engine": "30+70 ADAPTIVE CONSENSUS",
                    "error": self.error,
                    "message": "Scan error. Check Render logs.",
                }
                return self.latest
        finally:
            with self.lock:
                self.busy = False
                if self.latest:
                    self.latest["busy"] = False

    def _loop(self):
        # Connect and scan immediately; never sleep for a candle warmup.
        while not self.stop_event.is_set():
            try:
                if self.feed is None:
                    self.start_feed()
                self.scan_now()
            except Exception:
                traceback.print_exc()
            self.stop_event.wait(SCAN_INTERVAL)

    def analyze(self, pair):
        return analyze_pair(pair, self.store, PERIOD)

    def state(self):
        with self.lock:
            base = dict(self.latest)
            if not base:
                base = {
                    "signals": [], "previews": [], "results": [],
                    "signal_count": 0, "preview_count": 0,
                    "scan_meta": {"minimum_candles": 8, "preview_minimum_candles": 2,
                                  "ready": 0, "preview": 0, "waiting": 0},
                }
            base.update({
                "running": self.running,
                "busy": self.busy,
                "connection": self.connection,
                "timeframe": "M1",
                "engine": "30+70 ADAPTIVE CONSENSUS",
                "sensor_count": 100,
                "scanner_count": 30,
                "confirmation_count": 70,
                "pairs": len(self.assets),
                "assets": self.assets,
                "last_scan": int(self.last_scan) if self.last_scan else 0,
                "error": self.error,
                "message": self.message if not base.get("message") else base.get("message"),
                "history": list(self.history),
            })
            return base

    def close(self):
        self.stop()
        try:
            if self.feed:
                self.feed.close()
        except Exception:
            pass
        try:
            self.store.close()
        except Exception:
            pass


APP = Scanner()


HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QUOTEX 100 AI ULTRA</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#07111f;color:#edf5ff;font-family:Arial,sans-serif}
main{max-width:980px;margin:auto;padding:16px}.head{padding:18px;border:1px solid #203751;border-radius:16px;background:#0d1c2e}
h1{font-size:22px;margin:0 0 7px}.sub{color:#9fb4ca;font-size:13px}
.actions{display:flex;gap:10px;margin:14px 0;flex-wrap:wrap}button{border:0;border-radius:12px;padding:14px 20px;font-size:16px;font-weight:800;background:#16a36a;color:white}
button.stop{background:#b83d4a}button.scan{background:#245edb}.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:9px}
.stat,.panel{background:#0d1c2e;border:1px solid #203751;border-radius:13px;padding:13px}.stat b{display:block;font-size:21px;margin-top:5px}
.small{font-size:12px;color:#9fb4ca}.status{margin:12px 0;padding:12px;border-radius:10px;background:#14283e;color:#cce5ff}
h2{font-size:17px;margin:18px 0 9px}.signal{display:flex;justify-content:space-between;gap:8px;align-items:center;padding:11px 0;border-bottom:1px solid #203751}
.pair{font-weight:800}.up{color:#35dc91;font-weight:900}.down{color:#ff6b75;font-weight:900}.wait{color:#ffd36b;font-weight:900}
.tag{font-size:11px;color:#9fb4ca}.reason{font-size:12px;color:#9fb4ca;margin-top:4px}
.notice{font-size:12px;line-height:1.5;color:#9fb4ca;margin-top:15px}
@media(max-width:540px){main{padding:10px}.stats{grid-template-columns:repeat(2,1fr)}h1{font-size:19px}.signal{align-items:flex-start}}
</style></head>
<body><main>
<div class="head"><h1>QUOTEX 100 AI ULTRA</h1><div class="sub">QX QUANT · 30 SCANNER + 70 CONFIRMATION · OTC M1</div></div>
<div class="actions"><button onclick="act('/api/start')">⭐ START / GENERATE</button><button class="scan" onclick="act('/api/scan')">SCAN NOW</button><button class="stop" onclick="act('/api/stop')">STOP</button></div>
<div class="stats">
<div class="stat"><span class="small">CONNECTION</span><b id="conn">--</b></div>
<div class="stat"><span class="small">OTC PAIRS</span><b id="pairs">0</b></div>
<div class="stat"><span class="small">TICKS</span><b id="ticks">0</b></div>
<div class="stat"><span class="small">CANDLES</span><b id="candles">0</b></div>
<div class="stat"><span class="small">PREVIEW</span><b id="preview">0</b></div>
<div class="stat"><span class="small">CONFIRMED</span><b id="confirmed">0</b></div>
</div><div class="status" id="message">Ready. Press START.</div>
<h2>LIVE SIGNAL RESULTS</h2><div class="panel"><div id="results" class="small">Press START to scan immediately.</div></div>
<div class="notice">Signal-only dashboard. No auto trading. PREVIEW is an early technical indication based on limited candle history. CONFIRMED requires at least 8 genuine closed M1 candles. Signals are not guaranteed and can be wrong.</div>
</main>
<script>
async function act(path){try{await fetch(path,{method:path==='/api/start'||path==='/api/stop'||path==='/api/scan'?'POST':'GET'});await refresh()}catch(e){document.getElementById('message').textContent='Request failed: '+e}}
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function refresh(){try{let r=await fetch('/api/state',{cache:'no-store'});let d=await r.json();
document.getElementById('conn').textContent=d.connection||'--';document.getElementById('pairs').textContent=d.pairs||0;
document.getElementById('ticks').textContent=d.ticks||0;document.getElementById('candles').textContent=d.candles||0;
document.getElementById('preview').textContent=d.preview_count??(d.previews||[]).length;
document.getElementById('confirmed').textContent=d.signal_count??(d.signals||[]).length;
document.getElementById('message').textContent=d.message||d.error||'';
let rows=d.results||[];let html='';
for(let x of rows){let s=x.signal||x.direction||'WAIT';let cls=s==='UP'?'up':s==='DOWN'?'down':'wait';
html+=`<div class="signal"><div><div class="pair">${esc(x.asset||x.pair)}</div><div class="reason">${esc(x.reason||'')}</div></div><div style="text-align:right"><div class="${cls}">${esc(s)}</div><div class="tag">${esc(x.status||x.type||'WAIT')} · ${esc(x.confidence||0)}%</div><div class="tag">${esc(x.candles||0)} candles</div></div></div>`}
document.getElementById('results').innerHTML=html||'No pair data yet. Check connection and feed status.';
}catch(e){document.getElementById('message').textContent='Dashboard refresh error: '+e}}
refresh();setInterval(refresh,2500);
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def _send(self, status, body, content_type="application/json; charset=utf-8"):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/":
            return self._send(200, HTML, "text/html; charset=utf-8")
        if path in ("/api/state", "/api/health", "/health"):
            state = APP.state()
            if path == "/api/health" or path == "/health":
                return self._send(200, json.dumps({
                    "ok": True, "service": "30+70 ADAPTIVE CONSENSUS",
                    "timeframe": "M1", "connection": state.get("connection"),
                }))
            return self._send(200, json.dumps(state, ensure_ascii=False))
        if path == "/api/analyze":
            pair = parse_qs(parsed.query).get("pair", [""])[0]
            if not pair:
                return self._send(400, json.dumps({"error": "pair is required"}))
            return self._send(200, json.dumps(APP.analyze(pair), ensure_ascii=False))
        if path == "/api/catalog":
            return self._send(200, json.dumps({"assets": APP.assets}))
        if path == "/api/journal":
            return self._send(200, json.dumps(list(APP.history)))
        return self._send(404, json.dumps({"error": "Not found"}))

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/start":
            APP.start()
            return self._send(200, json.dumps({"ok": True, "state": APP.state()}))
        if path == "/api/stop":
            return self._send(200, json.dumps({"ok": True, "state": APP.stop()}))
        if path == "/api/scan":
            return self._send(200, json.dumps({"ok": True, "state": APP.scan_now()}))
        return self._send(404, json.dumps({"error": "Not found"}))

    def log_message(self, fmt, *args):
        print("HTTP:", fmt % args, flush=True)


def main():
    print("QUOTEX AI SIGNAL DASHBOARD STARTED:", PORT, flush=True)
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        APP.close()
        server.server_close()


if __name__ == "__main__":
    main()