#!/usr/bin/env python3
"""Quotex OTC M1 Hybrid AI Scanner Dashboard."""

import os
import json
import time
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from candle_store import CandleStore, MultiFeed
from scan import scan_all

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 3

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


class ScannerApp:
    def __init__(self):
        self.store = CandleStore()
        self.feed = None
        self.running = True
        self.results = []
        self.last_scan = None
        self.last_error = ""
        self.lock = threading.RLock()

    def start_feed(self):
        try:
            self.feed = MultiFeed(self.store, periods=[PERIOD])
            self.feed.start(PAIRS)
        except Exception:
            self.last_error = traceback.format_exc()

    def scan(self):
        while True:
            try:
                if self.running:
                    rows = scan_all(
                        self.store,
                        periods=[PERIOD],
                        engine="hybrid",
                    )
                    with self.lock:
                        self.results = rows or []
                        self.last_scan = time.time()
                        self.last_error = ""
            except Exception:
                self.last_error = traceback.format_exc()

            time.sleep(SCAN_INTERVAL)

    def state(self):
        with self.lock:
            rows = list(self.results)

        candles = 0
        ticks = 0

        try:
            candles = self.store.count_candles()
        except Exception:
            pass

        try:
            ticks = self.store.count_ticks()
        except Exception:
            pass

        up = down = ready = 0
        signals = []

        for row in rows:
            values = row.get("values") or {}
            engines = values.get("engine_votes") or {}
            sensor = engines.get("ai_sensor") or {}

            sensor_action = str(
                sensor.get("action", "WAIT")
            ).upper()

            if sensor_action in ("CALL", "UP"):
                up += 1
                ready += 1
            elif sensor_action in ("PUT", "DOWN"):
                down += 1
                ready += 1

            action = str(
                row.get("action")
                or row.get("signal")
                or "WAIT"
            ).upper()

            if action in ("CALL", "UP"):
                action = "UP"
            elif action in ("PUT", "DOWN"):
                action = "DOWN"
            else:
                action = "WAIT"

            confidence = float(row.get("confidence") or 0)

            if confidence <= 1:
                confidence *= 100

            sensor_confidence = float(
                sensor.get("confidence") or 0
            )

            if sensor_confidence <= 1:
                sensor_confidence *= 100

            signals.append({
                "pair": row.get("pair") or row.get("symbol", "?"),
                "signal": action,
                "confidence": round(confidence, 1),
                "sensor": sensor_action,
                "sensor_confidence": round(sensor_confidence, 1),
            })

        return {
            "running": self.running,
            "connection": "CONNECTED" if self.feed else "STARTING",
            "timeframe": "M1",
            "pairs": PAIRS,
            "pair_count": len(PAIRS),
            "candles": candles,
            "ticks": ticks,
            "results": len(signals),
            "up": up,
            "down": down,
            "ready": ready,
            "last_scan": self.last_scan,
            "signals": signals,
            "error": self.last_error[-1500:],
        }


app = ScannerApp()

HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Quotex OTC AI Scanner</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#080d18;color:#eaf1ff;
font-family:Arial,sans-serif;padding:15px}
header{text-align:center;padding:15px 5px}
h1{font-size:25px;color:#00e5ff;margin:5px}
.sub{color:#8293ad;font-size:12px}
.stats{display:grid;grid-template-columns:repeat(2,1fr);
gap:10px;margin:15px 0}
.card{background:#111c2e;border:1px solid #24354d;
border-radius:12px;padding:15px}
.card small{color:#8ca0bd}
.number{font-size:27px;font-weight:bold;margin-top:8px}
.green{color:#00e69a}
.red{color:#ff526c}
.cyan{color:#00d9ff}
.buttons{display:flex;gap:10px;margin:15px 0}
button{flex:1;padding:13px;border:0;border-radius:9px;
font-weight:bold;background:#00c9e8;color:#06101c}
button.stop{background:#ff526c;color:white}
.panel{background:#111c2e;border-radius:12px;
padding:15px;margin:13px 0;border:1px solid #24354d}
.status{font-size:18px;font-weight:bold;margin:8px 0}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:12px 7px;
border-bottom:1px solid #26364d}
th{color:#8fa6c4}
.up{color:#00e69a;font-weight:bold}
.down{color:#ff526c;font-weight:bold}
.wait{color:#ffc857;font-weight:bold}
.pairs{display:grid;grid-template-columns:repeat(2,1fr);
gap:7px;font-size:12px;color:#9fb1ca}
.pair{background:#0b1423;padding:9px;border-radius:6px}
#error{color:#ff6377;white-space:pre-wrap;font-size:11px}
.table-wrap{overflow-x:auto}
</style>
</head>
<body>

<header>
<h1>QUOTEX OTC AI SCANNER</h1>
<div class="sub">LIVE M1 • 5 ENGINE HYBRID • AI SENSOR</div>
<div id="connection" class="status green">CONNECTING...</div>
</header>

<div class="buttons">
<button onclick="control('start')">START</button>
<button class="stop" onclick="control('stop')">STOP</button>
<button onclick="loadData()">REFRESH</button>
</div>

<div class="stats">
<div class="card"><small>OTC PAIRS</small>
<div class="number cyan" id="pairs">0</div></div>
<div class="card"><small>SAVED CANDLES</small>
<div class="number" id="candles">0</div></div>
<div class="card"><small>SAVED TICKS</small>
<div class="number" id="ticks">0</div></div>
<div class="card"><small>SIGNAL RESULTS</small>
<div class="number cyan" id="results">0</div></div>
</div>

<div class="panel">
<b>AI SENSOR STATUS</b>
<div class="status" id="sensor">WAITING</div>
<div id="sensorCount">UP: 0 | DOWN: 0 | READY: 0</div>
</div>

<div class="panel">
<b>HYBRID SIGNALS — M1</b>
<div class="table-wrap">
<table>
<thead><tr>
<th>PAIR</th><th>SIGNAL</th>
<th>CONFIDENCE</th><th>AI SENSOR</th>
</tr></thead>
<tbody id="signals">
<tr><td colspan="4">Waiting for data...</td></tr>
</tbody>
</table>
</div>
</div>

<div class="panel">
<b>OTC PAIRS</b>
<div class="pairs" id="pairList"></div>
</div>

<div class="panel">
<b>LAST SCAN</b>
<div id="lastScan">Waiting...</div>
</div>

<div class="panel">
<b>ERROR LOG</b>
<div id="error">No errors</div>
</div>

<script>
async function loadData(){
 try{
  const r=await fetch('/api/state',{cache:'no-store'});
  const d=await r.json();

  document.getElementById('connection').textContent=
    d.connection+' • '+(d.running?'RUNNING':'STOPPED');

  document.getElementById('pairs').textContent=d.pair_count;
  document.getElementById('candles').textContent=d.candles;
  document.getElementById('ticks').textContent=d.ticks;
  document.getElementById('results').textContent=d.results;

  document.getElementById('sensorCount').textContent=
    `UP: ${d.up} | DOWN: ${d.down} | READY: ${d.ready}`;

  document.getElementById('sensor').textContent=
    d.ready>0?'AI SENSOR ACTIVE':'WAITING FOR CANDLE DATA';

  document.getElementById('sensor').className=
    'status '+(d.ready>0?'green':'wait');

  document.getElementById('pairList').innerHTML=
    d.pairs.map(p=>`<div class="pair">${p}</div>`).join('');

  document.getElementById('signals').innerHTML=
    d.signals.length?d.signals.map(s=>{
      let cls=s.signal==='UP'?'up':
              s.signal==='DOWN'?'down':'wait';
      return `<tr>
      <td>${s.pair}</td>
      <td class="${cls}">${s.signal}</td>
      <td>${s.confidence.toFixed(1)}%</td>
      <td>${s.sensor} (${s.sensor_confidence.toFixed(1)}%)</td>
      </tr>`;
    }).join('') :
    '<tr><td colspan="4">No signals yet. Waiting for candle data...</td></tr>';

  document.getElementById('lastScan').textContent=
    d.last_scan?
    new Date(d.last_scan*1000).toLocaleTimeString():'Waiting...';

  document.getElementById('error').textContent=
    d.error||'No errors';

 }catch(e){
  document.getElementById('connection').textContent=
    'CONNECTION ERROR';
 }
}

async function control(action){
 try{
  await fetch('/api/'+action,{method:'POST'});
  loadData();
 }catch(e){}
}

loadData();
setInterval(loadData,3000);
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):

    def send_data(self, data, content_type="application/json"):
        body = (
            data.encode()
            if isinstance(data, str)
            else json.dumps(data).encode()
        )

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
            app.running = True
            return self.send_data({"ok": True})

        if path == "/api/stop":
            app.running = False
            return self.send_data({"ok": True})

        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args)


def main():
    app.start_feed()

    threading.Thread(
        target=app.scan,
        daemon=True,
    ).start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Dashboard running on {HOST}:{PORT}")
    server.serve_forever()


if __name__ == "__main__":
    main()