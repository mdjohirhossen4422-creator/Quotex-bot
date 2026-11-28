#!/usr/bin/env python3
"""Mobile dashboard for the Quotex OTC M1 hybrid scanner.

This dashboard reads candles from CandleStore, starts MultiFeed using the
constructor API, and displays the report returned by scan_all().
It does not place trades.
"""

import json
import os
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from candle_store import CandleStore, MultiFeed
from scan import scan_all

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5

# MultiFeed filters this list against the live instrument catalogue.
# If an item is not available from the feed, it will be skipped by MultiFeed.
PAIRS = [
    "ATOUSD_otc", "AUDCAD_otc", "AUDCHF_otc",
    "AUDJPY_otc", "AUDNZD_otc", "AUDUSD_otc",
    "AVAUSD_otc", "AXSUSD_otc", "BCHUSD_otc",
    "BNBUSD_otc", "BRLUSD_otc", "BTCUSD_otc",
    "CADCHF_otc", "CADJPY_otc", "CHFJPY_otc",
    "DASUSD_otc", "DOTUSD_otc", "ETCUSD_otc",
    "ETHUSD_otc", "EURAUD_otc", "EURCAD_otc",
    "EURCHF_otc", "EURGBP_otc", "EURJPY_otc",
    "EURNZD_otc", "EURUSD_otc", "GBPAUD_otc",
    "GBPCAD_otc", "GBPCHF_otc", "GBPJPY_otc",
    "GBPNZD_otc", "GBPUSD_otc", "LINUSD_otc",
    "LTCUSD_otc", "NZDCAD_otc", "NZDCHF_otc",
    "NZDJPY_otc", "NZDUSD_otc", "SOLUSD_otc",
    "TONUSD_otc",
]


def as_percent(value):
    """Convert a 0..1 or 0..100 score to a safe display percentage."""
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    if 0 <= number <= 1:
        number *= 100
    return round(max(0.0, min(100.0, number)), 1)


class ScannerApp:
    def __init__(self):
        self.store = CandleStore()
        self.feed = None
        self.running = True
        self.report = {}
        self.last_scan = None
        self.last_error = ""
        self.lock = threading.RLock()

    def start_feed(self):
        """MultiFeed connects and subscribes in its constructor."""
        try:
            self.feed = MultiFeed(
                assets=PAIRS,
                periods=[PERIOD],
                store=self.store,
            )
            print("FEED STATUS:", self.feed.status(), flush=True)
        except Exception:
            with self.lock:
                self.last_error = traceback.format_exc()
            print(self.last_error, flush=True)

    def scan_loop(self):
        while True:
            if self.running:
                try:
                    # scan_all returns a report dictionary, not a list.
                    report = scan_all(
                        self.store,
                        periods=[PERIOD],
                        engine="hybrid",
                        top=200,
                        include_neutral=True,
                    )
                    if not isinstance(report, dict):
                        raise TypeError("scan_all() did not return a dictionary")

                    with self.lock:
                        self.report = report
                        self.last_scan = time.time()
                        report_error = report.get("error") or ""
                        errors = report.get("errors") or []
                        self.last_error = str(report_error)
                        if not self.last_error and errors:
                            self.last_error = "\n".join(map(str, errors[:5]))
                except Exception:
                    with self.lock:
                        self.last_error = traceback.format_exc()
                    print(self.last_error, flush=True)

            time.sleep(SCAN_INTERVAL)

    def state(self):
        with self.lock:
            report = dict(self.report)
            last_scan = self.last_scan
            error = self.last_error
            running = self.running

        feed_status = {}
        if self.feed is not None:
            try:
                feed_status = self.feed.status()
            except Exception as exc:
                error = (error + "\n" + repr(exc)).strip()

        raw_signals = report.get("signals") or []
        signals = []
        sensor_up = 0
        sensor_down = 0

        for row in raw_signals:
            values = row.get("values") or {}
            # scan.py places the sensor details at values["ai_sensor"].
            sensor = values.get("ai_sensor") or {}
            sensor_action = str(sensor.get("action") or "NEUTRAL").upper()

            if sensor_action in ("CALL", "UP"):
                sensor_up += 1
            elif sensor_action in ("PUT", "DOWN"):
                sensor_down += 1

            action = str(row.get("action") or "NEUTRAL").upper()
            if action in ("CALL", "UP"):
                signal = "CALL"
            elif action in ("PUT", "DOWN"):
                signal = "PUT"
            else:
                signal = "WAIT"

            signals.append({
                "pair": str(row.get("asset") or row.get("symbol") or "?"),
                "signal": signal,
                "confidence": as_percent(row.get("confidence")),
                "score": as_percent(row.get("score")),
                "agreement": as_percent(values.get("agreement")),
                "sensor": sensor_action,
                "sensor_confidence": as_percent(sensor.get("confidence")),
                "note": str(row.get("note") or ""),
                "entry_in": int(row.get("entry_in") or 0),
                "expires_in": int(row.get("expires_in") or 0),
            })

        connected = bool(feed_status.get("connected"))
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
            "pairs": PAIRS,
            "pair_count": len(PAIRS),
            "candles": self.store.total,
            "ticks": self.store.tick_total,
            "scanned": int(report.get("scanned") or 0),
            "ready": int(report.get("ready") or 0),
            "waiting": int(report.get("waiting") or 0),
            "signal_count": int(report.get("signal_count") or 0),
            "results": int(report.get("signal_count") or 0),
            "sensor_up": sensor_up,
            "sensor_down": sensor_down,
            "last_scan": last_scan,
            "message": str(report.get("message") or "Waiting for candle data"),
            "signals": signals,
            "feed": feed_status,
            "error": error[-2000:],
        }


app = ScannerApp()

HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#080d18">
<title>Quotex OTC AI Scanner</title>
<style>
*{box-sizing:border-box}
body{margin:0;padding:14px;background:#080d18;color:#eaf1ff;font-family:Arial,sans-serif}
header{text-align:center;padding:14px 4px}
h1{font-size:22px;color:#00e5ff;margin:5px}
.sub,.muted{color:#91a3bd;font-size:12px}
.status{font-size:15px;font-weight:bold;margin:10px 0}
.green,.call{color:#00e69a}.red,.put{color:#ff526c}.cyan{color:#00d9ff}.wait{color:#ffc857}
.buttons{display:flex;gap:8px;margin:14px 0}
button{flex:1;padding:12px 5px;border:0;border-radius:9px;font-weight:bold;background:#00c9e8;color:#06101c}
button.stop{background:#ff526c;color:white}
.stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin:12px 0}
.card,.panel{background:#111c2e;border:1px solid #24354d;border-radius:12px;padding:14px}
.card small{color:#8ca0bd;font-size:11px}
.number{font-size:25px;font-weight:bold;margin-top:7px}
.panel{margin:12px 0;overflow:hidden}
.panel b{display:block;margin-bottom:10px}
.table-wrap{overflow-x:auto}
table{width:100%;min-width:470px;border-collapse:collapse;font-size:12px}
th,td{text-align:left;padding:11px 7px;border-bottom:1px solid #26364d}
th{color:#8fa6c4}
.pairs{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:7px;font-size:12px;color:#9fb1ca}
.pair{background:#0b1423;padding:9px;border-radius:6px}
#error{color:#ff6377;white-space:pre-wrap;font-size:11px;overflow-wrap:anywhere}
.note{font-size:11px;color:#9fb1ca;margin-top:9px}
@media(min-width:700px){body{max-width:1050px;margin:auto}.stats{grid-template-columns:repeat(4,minmax(0,1fr))}.pairs{grid-template-columns:repeat(4,minmax(0,1fr))}}
</style>
</head>
<body>
<header>
<h1>QUOTEX OTC AI SCANNER</h1>
<div class="sub">LIVE M1 • 5-ENGINE HYBRID • AI SENSOR</div>
<div id="connection" class="status wait">CONNECTING...</div>
<div id="message" class="muted">Waiting for feed...</div>
</header>

<div class="buttons">
<button onclick="control('start')">START SCAN</button>
<button class="stop" onclick="control('stop')">STOP SCAN</button>
<button onclick="loadData()">REFRESH</button>
</div>

<div class="stats">
<div class="card"><small>OTC PAIRS CONFIGURED</small><div class="number cyan" id="pairs">0</div></div>
<div class="card"><small>SAVED CANDLES</small><div class="number" id="candles">0</div></div>
<div class="card"><small>SAVED TICKS</small><div class="number" id="ticks">0</div></div>
<div class="card"><small>CALL / PUT SIGNALS</small><div class="number cyan" id="results">0</div></div>
<div class="card"><small>PAIRS SCANNED</small><div class="number" id="scanned">0</div></div>
<div class="card"><small>PAIRS READY</small><div class="number" id="ready">0</div></div>
<div class="card"><small>PAIRS WAITING</small><div class="number" id="waiting">0</div></div>
<div class="card"><small>HYBRID SIGNAL COUNT</small><div class="number cyan" id="signalCount">0</div></div>
</div>

<div class="panel">
<b>AI SENSOR VOTES</b>
<div id="sensor" class="status wait">WAITING FOR CANDLES</div>
<div id="sensorCount" class="muted">CALL: 0 | PUT: 0</div>
</div>

<div class="panel">
<b>HYBRID SIGNALS — M1</b>
<div class="table-wrap"><table>
<thead><tr><th>PAIR</th><th>SIGNAL</th><th>SCORE</th><th>AGREEMENT</th><th>AI SENSOR</th></tr></thead>
<tbody id="signals"><tr><td colspan="5">Waiting for data...</td></tr></tbody>
</table></div>
<div class="note">Score/confidence is an indicator score, not a guaranteed win probability. Signals are informational; this dashboard does not trade.</div>
</div>

<div class="panel"><b>CONFIGURED OTC PAIRS</b><div class="pairs" id="pairList"></div></div>
<div class="panel"><b>LAST SCAN</b><div id="lastScan" class="muted">Waiting...</div></div>
<div class="panel"><b>ERROR LOG</b><div id="error">No errors</div></div>

<script>
const el=id=>document.getElementById(id);
function addCell(row,text,cls){
 const td=document.createElement('td');td.textContent=text;if(cls)td.className=cls;row.appendChild(td);
}
async function loadData(){
 try{
  const response=await fetch('/api/state',{cache:'no-store'});
  if(!response.ok)throw new Error('HTTP '+response.status);
  const d=await response.json();
  el('connection').textContent=d.connection+' • '+(d.running?'SCANNING':'SCAN PAUSED');
  el('connection').className='status '+(d.connection==='CONNECTED'?'green':d.connection==='ERROR'?'red':'wait');
  el('message').textContent=d.message||'';
  for(const id of ['pairs','candles','ticks','results','scanned','ready','waiting'])el(id).textContent=d[id]??0;
  el('signalCount').textContent=d.signal_count??0;
  el('sensorCount').textContent='CALL: '+d.sensor_up+' | PUT: '+d.sensor_down;
  const sensorReady=(d.sensor_up+d.sensor_down)>0;
  el('sensor').textContent=sensorReady?'AI SENSOR HAS DIRECTIONAL VOTES':'WAITING FOR CANDLE DATA';
  el('sensor').className='status '+(sensorReady?'green':'wait');

  el('pairList').replaceChildren();
  (d.pairs||[]).forEach(pair=>{const div=document.createElement('div');div.className='pair';div.textContent=pair;el('pairList').appendChild(div)});

  el('signals').replaceChildren();
  if(!(d.signals||[]).length){
   const tr=document.createElement('tr');addCell(tr,'No signal rows yet. Waiting for closed candles.');el('signals').appendChild(tr);
  }else{
   d.signals.forEach(s=>{
    const tr=document.createElement('tr');
    addCell(tr,s.pair);
    addCell(tr,s.signal,s.signal==='CALL'?'call':s.signal==='PUT'?'put':'wait');
    addCell(tr,Number(s.confidence||0).toFixed(1)+'%');
    addCell(tr,Number(s.agreement||0).toFixed(1)+'%');
    addCell(tr,s.sensor+' ('+Number(s.sensor_confidence||0).toFixed(1)+'%)');
    el('signals').appendChild(tr);
   });
  }
  el('lastScan').textContent=d.last_scan?new Date(d.last_scan*1000).toLocaleString():'Waiting...';
  el('error').textContent=d.error||'No errors';
 }catch(error){
  el('connection').textContent='CONNECTION ERROR';
  el('connection').className='status red';
  el('error').textContent=String(error);
 }
}
async function control(action){
 try{
  const response=await fetch('/api/'+action,{method:'POST'});
  if(!response.ok)throw new Error('HTTP '+response.status);
  await loadData();
 }catch(error){el('error').textContent=String(error)}
}
loadData();
setInterval(loadData,3000);
</script>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def send_data(self, data, content_type="application/json; charset=utf-8"):
        body = data.encode("utf-8") if isinstance(data, str) else json.dumps(data).encode("utf-8")
        self.send_response(200)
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
    app.start_feed()
    threading.Thread(target=app.scan_loop, daemon=True, name="scanner").start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Dashboard running on {HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    finally:
        if app.feed is not None:
            app.feed.close()
        app.store.close()


if __name__ == "__main__":
    main()