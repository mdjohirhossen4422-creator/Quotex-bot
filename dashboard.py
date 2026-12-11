#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA
Live OTC M1 analysis dashboard.
Signal-only. No auto trading. No guaranteed results.
"""

import os
import json
import time
import threading
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import scan as scanner
from candle_store import CandleStore, MultiFeed


# ---------------- CONFIG ----------------

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 15

SENSOR_COUNT = getattr(scanner, "SENSOR_COUNT", 100)
FAMILIES = getattr(
    scanner,
    "FAMILIES",
    getattr(scanner, "SENSOR_FAMILIES", [])
)

scan_all = scanner.scan_all


def number(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


# ---------------- TELEGRAM ----------------

try:
    from telegram_bot import telegram_ready, send_signal, send_test
except Exception:
    def telegram_ready():
        return False

    def send_signal(row):
        return False

    def send_test():
        return False


# ---------------- BOT ----------------

class Bot:

    def __init__(self):
        os.makedirs("data", exist_ok=True)

        self.store = CandleStore(
            os.environ.get("CANDLE_DB", "data/candles.db")
        )

        self.feed = None
        self.assets = []

        self.running = True
        self.busy = False
        self.error = ""

        self.latest = {}
        self.history = deque(maxlen=150)

        self.last_scan = 0
        self.scan_count = 0
        self.last_report = {}

        self.lock = threading.RLock()
        self.scan_lock = threading.Lock()
        self.feed_lock = threading.Lock()

        self.request_scan = threading.Event()
        self.sent_alerts = set()

    # ------------ FEED ------------

    def connect_feed(self):
        if not self.feed_lock.acquire(blocking=False):
            return

        candidate = None

        try:
            print("CONNECTING TO MARKETQX...", flush=True)

            candidate = MultiFeed(
                assets=None,
                periods=[PERIOD],
                store=self.store,
                wait_instruments=75,
                verbose=True,
            )

            status = candidate.status() or {}
            assets = list(candidate.assets or [])

            if not assets:
                raise RuntimeError(
                    "No OTC pairs discovered from MarketQX"
                )

            if not status.get("connected"):
                raise RuntimeError(
                    "Market feed is not connected: " + str(status)
                )

            with self.lock:
                old = self.feed
                self.feed = candidate
                self.assets = sorted(set(assets))
                self.error = ""

            candidate = None

            if old:
                try:
                    old.close()
                except Exception:
                    pass

            print(
                "MARKET CONNECTED:",
                len(self.assets),
                "OTC PAIRS",
                flush=True,
            )

            self.request_scan.set()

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
                current = self.feed

            if current is None:
                self.connect_feed()

            else:
                try:
                    status = current.status() or {}

                    if not status.get("connected"):
                        print("FEED DISCONNECTED", flush=True)

                        with self.lock:
                            if self.feed is current:
                                self.feed = None
                                self.assets = []

                        try:
                            current.close()
                        except Exception:
                            pass

                except Exception:
                    self.error = traceback.format_exc()

            time.sleep(FEED_RETRY)

    # ------------ SCANNER ------------

    def scan_once(self):
        if not self.scan_lock.acquire(blocking=False):
            return False

        with self.lock:
            self.busy = True

        try:
            with self.lock:
                assets = list(self.assets)

            if not assets:
                try:
                    assets = self.store.get_assets() or []
                except Exception:
                    assets = []

            if not assets:
                self.error = "WAITING FOR OTC PAIRS"
                return False

            # IMPORTANT:
            # scan.py accepts assets and feed as keyword arguments.
            report = scan_all(
                assets=assets,
                feed=self.store,
                engine="hybrid",
                top=300,
                include_neutral=True,
                period=PERIOD,
            )

            if not isinstance(report, dict):
                raise RuntimeError(
                    "scan_all returned an invalid report"
                )

            rows = report.get("results", [])

            if not isinstance(rows, list):
                rows = []

            now = time.time()

            with self.lock:
                self.last_report = report
                self.last_scan = now
                self.scan_count += 1

                for row in rows:
                    if not isinstance(row, dict):
                        continue

                    pair = str(
                        row.get("asset")
                        or row.get("symbol")
                        or ""
                    )

                    if not pair:
                        continue

                    direction = str(
                        row.get("direction", "WAIT")
                    ).upper()

                    if direction not in ("UP", "DOWN"):
                        direction = "WAIT"

                    status = str(
                        row.get("status", "WAIT")
                    ).upper()

                    if status not in (
                        "PREVIEW",
                        "CONFIRMED",
                        "WAIT",
                    ):
                        status = "WAIT"

                    item = {
                        "pair": pair,
                        "asset": pair,
                        "direction": direction,
                        "action": (
                            "CALL" if direction == "UP"
                            else "PUT" if direction == "DOWN"
                            else "WAIT"
                        ),
                        "confidence": row.get("confidence", 0),
                        "agreement": row.get("agreement", 0),
                        "family_agreement": row.get(
                            "family_agreement", 0
                        ),
                        "sensor_agreement": row.get(
                            "sensor_agreement", 0
                        ),
                        "ready_sensors": row.get(
                            "ready_sensors", 0
                        ),
                        "total_sensors": row.get(
                            "total_engines", SENSOR_COUNT
                        ),
                        "ready_engines": row.get(
                            "ready_engines", 0
                        ),
                        "candles": row.get("candles", 0),
                        "status": status,
                        "preview": status == "PREVIEW",
                        "entry_at": row.get("entry_at"),
                        "entry_close": row.get("entry_close"),
                        "note": row.get(
                            "note",
                            row.get("reason", "")
                        ),
                        "family_votes": row.get(
                            "family_votes",
                            row.get("engine_votes", {})
                        ),
                        "time": now,
                    }

                    previous = self.latest.get(pair)
                    self.latest[pair] = item

                    if direction in ("UP", "DOWN"):
                        signal_key = (
                            pair,
                            str(item["entry_at"]),
                            direction,
                        )

                        old_key = None

                        if previous:
                            old_key = (
                                pair,
                                str(previous.get("entry_at")),
                                previous.get("direction"),
                            )

                        if signal_key != old_key:
                            self.history.appendleft(dict(item))

                        if (
                            status == "CONFIRMED"
                            and signal_key not in self.sent_alerts
                        ):
                            self.sent_alerts.add(signal_key)

                            try:
                                send_signal(row)
                            except Exception as exc:
                                print(
                                    "TELEGRAM SEND ERROR:",
                                    repr(exc),
                                    flush=True,
                                )

                if len(self.sent_alerts) > 5000:
                    self.sent_alerts = set(
                        list(self.sent_alerts)[-2500:]
                    )

                self.error = ""

            print(
                "SCAN COMPLETE",
                "scanned=", report.get("scanned", 0),
                "ready=", report.get("ready", 0),
                "waiting=", report.get("waiting", 0),
                "UP=", report.get("call_count", 0),
                "DOWN=", report.get("put_count", 0),
                flush=True,
            )

            return True

        except Exception:
            self.error = traceback.format_exc()
            print("SCAN ERROR:", self.error, flush=True)
            return False

        finally:
            with self.lock:
                self.busy = False

            self.scan_lock.release()

    def trigger_scan(self):
        if self.scan_lock.locked():
            self.request_scan.set()
            return False

        threading.Thread(
            target=self.scan_once,
            daemon=True,
            name="instant-scan",
        ).start()

        return True

    def scan_loop(self):
        while True:
            self.request_scan.wait(SCAN_INTERVAL)
            self.request_scan.clear()

            if self.running:
                self.scan_once()

    # ------------ DATA ------------

    def get_candles(self, pair, limit=80):
        try:
            return self.store.get_candles(
                pair,
                PERIOD,
                limit,
            ) or []
        except Exception:
            return []

    # ------------ STATE ------------

    def state(self, selected="ALL"):
        with self.lock:
            assets = list(self.assets)
            latest = [
                dict(item)
                for item in self.latest.values()
            ]
            history = list(self.history)

            running = self.running
            busy = self.busy
            error = self.error

            report = dict(self.last_report)
            scan_count = self.scan_count
            last_scan = self.last_scan
            feed = self.feed

        feed_status = {}

        if feed:
            try:
                feed_status = feed.status() or {}
            except Exception:
                pass

        selected = selected or "ALL"

        matching = [
            item for item in latest
            if selected == "ALL"
            or item["pair"] == selected
        ]

        signals = [
            item for item in matching
            if item["direction"] in ("UP", "DOWN")
        ]

        signals.sort(
            key=lambda item: (
                item["status"] == "CONFIRMED",
                number(item["confidence"]),
                number(item["agreement"]),
            ),
            reverse=True,
        )

        confirmed = [
            item for item in signals
            if item["status"] == "CONFIRMED"
        ]

        previews = [
            item for item in signals
            if item["status"] == "PREVIEW"
        ]

        if confirmed:
            message = "CONFIRMED SETUP AVAILABLE"
        elif previews:
            message = "PREVIEW ONLY — WAIT FOR CONFIRMATION"
        elif busy:
            message = "ANALYZING LIVE MARKET..."
        elif not assets:
            message = "WAITING FOR OTC MARKET CONNECTION"
        else:
            message = "WAIT — NO STRONG SETUP"

        try:
            tg = bool(telegram_ready())
        except Exception:
            tg = False

        connected = bool(feed_status.get("connected"))

        candle_count = feed_status.get("candles", 0)
        tick_count = feed_status.get("ticks", 0)

        return {
            "running": running,
            "busy": busy,
            "connection": (
                "CONNECTED" if connected
                else "ERROR" if error
                else "STARTING"
            ),
            "timeframe": "M1",
            "engine": "100-SENSOR ADAPTIVE HYBRID",
            "sensor_count": SENSOR_COUNT,
            "families": list(FAMILIES),
            "pairs": assets,
            "pair_count": len(assets),
            "candles": candle_count,
            "ticks": tick_count,
            "scanned": report.get("scanned", 0),
            "ready": report.get("ready", 0),
            "waiting": report.get("waiting", 0),
            "call_count": report.get("call_count", 0),
            "put_count": report.get("put_count", 0),
            "signals": signals,
            "confirmed": confirmed,
            "previews": previews,
            "all_signals": matching,
            "history": [
                item for item in history
                if selected == "ALL"
                or item["pair"] == selected
            ],
            "message": message,
            "scan_count": scan_count,
            "last_scan": last_scan,
            "telegram_ready": tg,
            "error": error[-1800:],
        }


bot = Bot()


# ---------------- DASHBOARD HTML ----------------

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#080d19">
<title>QUOTEX 100 AI ULTRA</title>
<style>
*{box-sizing:border-box}
body{
margin:0;padding:14px;
background:radial-gradient(ellipse at top,#193b56,#080d19 60%);
color:#f5f8ff;font-family:Arial,system-ui,sans-serif
}
main{max-width:950px;margin:auto}
header{text-align:center;padding:20px 5px}
.brand{font-size:10px;letter-spacing:4px;color:#43dcf5;font-weight:bold}
h1{font-size:clamp(30px,8vw,45px);margin:10px 0}
.sub{font-size:10px;letter-spacing:2px;color:#91a6c1}
.pill{display:inline-flex;gap:8px;align-items:center;border:1px solid #30435d;border-radius:30px;padding:9px 14px;margin-top:12px;font-size:11px}
.dot{width:8px;height:8px;border-radius:50%;background:#ffd078}
.dot.on{background:#19e6a3;box-shadow:0 0 12px #19e6a3}
.panel{background:#111e31;border:1px solid #2a3e5b;border-radius:17px;padding:15px;margin-bottom:12px}
.grid{display:grid;grid-template-columns:1fr;gap:12px}
.heading{font-size:11px;letter-spacing:1.5px;font-weight:bold;margin-bottom:13px;color:#c7d6e9}
.controls{display:grid;grid-template-columns:1fr 1fr;gap:9px}
select,button{width:100%;min-height:48px;border-radius:12px;padding:11px;background:#162a43;color:white;border:1px solid #3b5575;font-size:13px}
select{grid-column:1/-1}
button{border:0;background:linear-gradient(100deg,#0786a7,#5155d8);font-weight:900}
button.alt{background:#1c304a;border:1px solid #3b5575}
button:disabled{opacity:.55}
.metrics{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:12px}
.metric{padding:12px;background:#0b1729;border:1px solid #253b57;border-radius:12px}
.metric span{display:block;font-size:9px;color:#91a6c1;letter-spacing:1px}
.metric b{display:block;font-size:21px;margin-top:4px}
.signal{min-height:225px;display:flex;flex-direction:column;justify-content:center;align-items:center;text-align:center;border:1px solid #40516b;border-radius:17px;background:#0c1729;padding:15px}
.signal.up{border-color:#19e6a3;background:radial-gradient(circle at top,#145a49,#10202d)}
.signal.down{border-color:#ff557f;background:radial-gradient(circle at top,#63263d,#25172a)}
.signal.preview{border-style:dashed}
.eyebrow{font-size:10px;letter-spacing:3px}
.direction{font-size:clamp(70px,18vw,105px);font-weight:1000;line-height:1;margin:10px}
.up .direction{color:#8dffd4}
.down .direction{color:#ffadc4}
.callput{font-size:17px;letter-spacing:3px;font-weight:bold}
.pairname{font-size:13px;margin-top:10px}
.note{font-size:10px;color:#c5d2e1;margin-top:8px}
.scoreline{display:flex;align-items:center;gap:15px;margin-top:13px}
.ring{width:70px;height:70px;display:grid;place-items:center;border-radius:50%;background:conic-gradient(#43dcf5 calc(var(--score)*1%),#263a52 0);position:relative;flex:none}
.ring:before{content:"";position:absolute;inset:6px;background:#111e31;border-radius:50%}
.ring b{position:relative}
.muted{font-size:10px;line-height:1.6;color:#91a6c1}
.chartbox{height:190px}
canvas{width:100%;height:100%;display:block}
.tablewrap{overflow-x:auto}
table{width:100%;min-width:370px;border-collapse:collapse;font-size:11px}
td,th{text-align:left;padding:10px 6px;border-bottom:1px solid #263a52}
th{font-size:9px;color:#91a6c1}
.uptext{color:#19e6a3}
.downtext{color:#ff557f}
.previewtext{color:#ffd078}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:140px;overflow:auto;background:#091321;padding:10px;border-radius:10px;color:#ffb6c4;font-size:10px}
footer{text-align:center;color:#7186a1;font-size:9px;padding:15px}
@media(min-width:720px){
body{padding:22px}
.grid.two{grid-template-columns:1fr 1fr}
.metrics{grid-template-columns:repeat(4,1fr)}
}
</style>
</head>
<body>
<main>
<header>
<div class="brand">QX QUANT • ADAPTIVE INTELLIGENCE</div>
<h1>100 AI ULTRA</h1>
<div class="sub">LIVE OTC • M1 • SIGNAL ONLY</div>
<div class="pill"><i class="dot" id="dot"></i><span id="connection">CONNECTING</span></div>
</header>

<div class="grid two">
<section class="panel">
<div class="heading">01 / MARKET CONTROL</div>
<div class="controls">
<select id="pair"><option value="ALL">ALL OTC PAIRS</option></select>
<button id="generate">⭐ START / GENERATE</button>
<button class="alt" id="toggle">PAUSE SCAN</button>
</div>
<p class="muted" id="message">Connecting to OTC feed...</p>
<div class="metrics">
<div class="metric"><span>OTC PAIRS</span><b id="pairs">0</b></div>
<div class="metric"><span>SCANNED</span><b id="scanned">0</b></div>
<div class="metric"><span>READY</span><b id="ready">0</b></div>
<div class="metric"><span>SCAN CYCLES</span><b id="cycles">0</b></div>
</div>
</section>

<section class="panel">
<div class="heading">02 / LIVE SIGNAL</div>
<div class="signal" id="signal">
<div class="eyebrow" id="signalstatus">MARKET DECISION</div>
<div class="direction" id="direction">WAIT</div>
<div class="callput" id="callput">NO SETUP</div>
<div class="pairname" id="signalpair">Waiting for OTC data</div>
<div class="note" id="signalnote">Press START to analyze</div>
</div>
<div class="scoreline">
<div class="ring" id="ring" style="--score:0"><b id="score">--</b></div>
<div><b>CONSENSUS SCORE</b>
<div class="muted">Not a win probability.</div>
<div class="muted" id="agreement">Agreement: --</div></div>
</div>
</section>
</div>

<section class="panel">
<div class="heading">03 / M1 CANDLE CHART — <span id="chartpair">SELECT PAIR</span></div>
<div class="chartbox"><canvas id="chart"></canvas></div>
<p class="muted">Chart shows stored OHLC candle data.</p>
</section>

<section class="panel">
<div class="heading">04 / ENGINE STATUS</div>
<div class="metrics">
<div class="metric"><span>SAVED CANDLES</span><b id="candles">0</b></div>
<div class="metric"><span>LIVE TICKS</span><b id="ticks">0</b></div>
<div class="metric"><span>UP SETUPS</span><b class="uptext" id="up">0</b></div>
<div class="metric"><span>DOWN SETUPS</span><b class="downtext" id="down">0</b></div>
</div>
<p class="muted" id="families"></p>
</section>

<section class="panel">
<div class="heading">05 / SIGNAL LIST</div>
<div class="tablewrap"><table>
<thead><tr><th>ASSET</th><th>DIRECTION</th><th>STATUS</th><th>SCORE</th><th>AGREEMENT</th></tr></thead>
<tbody id="signals"></tbody>
</table></div>
</section>

<section class="panel">
<div class="heading">06 / SIGNAL HISTORY</div>
<div class="tablewrap"><table>
<thead><tr><th>TIME</th><th>ASSET</th><th>DIRECTION</th><th>STATUS</th><th>SCORE</th></tr></thead>
<tbody id="history"></tbody>
</table></div>
</section>

<section class="panel">
<div class="heading">07 / SYSTEM DIAGNOSTICS</div>
<div class="muted" id="telegram">Telegram: checking...</div>
<pre id="error">No errors.</pre>
<p class="muted">
Signal-only. No auto trading. No guaranteed profit.
100 sensor tests are not 100 independent AI models.
PREVIEW is preliminary. CONFIRMED is a technical filter,
not a guarantee of a winning trade.
</p>
</section>
<footer>QX QUANT · M1 OTC · ANALYSIS ONLY</footer>
</main>

<script>
const $ = id => document.getElementById(id);
let currentPairs = "";
let lastChartPair = "";
let requestBusy = false;
let running = true;

async function api(path, method="GET") {
    const response = await fetch(path, {
        method,
        cache: "no-store"
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
        throw Error(data.error || "HTTP " + response.status);
    }
    return data;
}

function setWait(message) {
    $("signal").className = "signal";
    $("signalstatus").textContent = "MARKET DECISION";
    $("direction").textContent = "WAIT";
    $("callput").textContent = "NO STRONG SETUP";
    $("signalpair").textContent = message || "No setup";
    $("signalnote").textContent = "No forced prediction";
    $("score").textContent = "--";
    $("ring").style.setProperty("--score", 0);
    $("agreement").textContent = "Agreement: --";
}

function emptyRow(id, message, count) {
    const body = $(id);
    body.replaceChildren();
    const row = body.insertRow();
    const cell = row.insertCell();
    cell.colSpan = count;
    cell.textContent = message;
}

function updateTable(id, rows, history=false) {
    const body = $(id);
    body.replaceChildren();

    if (!rows.length) {
        emptyRow(
            id,
            history ? "No signal history" : "No strong setup — WAIT",
            5
        );
        return;
    }

    rows.slice(0, 50).forEach(item => {
        const row = body.insertRow();

        const values = history ? [
            item.time
                ? new Date(item.time * 1000).toLocaleTimeString()
                : "--",
            item.pair,
            item.direction,
            item.status,
            (item.confidence ?? 0) + "%"
        ] : [
            item.pair,
            item.direction,
            item.status,
            (item.confidence ?? 0) + "%",
            (item.agreement ?? 0) + "%"
        ];

        values.forEach((value, index) => {
            const cell = row.insertCell();
            cell.textContent = value ?? "--";

            if (
                (history && index === 2) ||
                (!history && index === 1)
            ) {
                cell.className =
                    item.direction === "UP"
                        ? "uptext"
                        : item.direction === "DOWN"
                            ? "downtext" : "";
            }

            if (item.status === "PREVIEW" && (
                (history && index === 3) ||
                (!history && index === 2)
            )) {
                cell.className = "previewtext";
            }
        });
    });
}

function renderSignal(item) {
    if (!item || !["UP", "DOWN"].includes(item.direction)) {
        setWait("No directional signal");
        return;
    }

    const up = item.direction === "UP";
    const preview = item.status === "PREVIEW";

    $("signal").className =
        "signal " + (up ? "up" : "down") +
        (preview ? " preview" : "");

    $("signalstatus").textContent = item.status;
    $("direction").textContent = item.direction;
    $("callput").textContent = up ? "CALL / UP" : "PUT / DOWN";
    $("signalpair").textContent = item.pair;
    $("signalnote").textContent = item.note || "";

    const score = Math.max(
        0,
        Math.min(100, Math.round(Number(item.confidence || 0)))
    );

    $("score").textContent = score + "%";
    $("ring").style.setProperty("--score", score);
    $("agreement").textContent =
        "Agreement: " + (item.agreement ?? 0) +
        "% · ready sensors: " + (item.ready_sensors ?? 0);
}

function updatePairs(pairs) {
    const key = pairs.join("|");
    if (key === currentPairs) return;

    const select = $("pair");
    const old = select.value;

    select.replaceChildren(new Option("ALL OTC PAIRS", "ALL"));

    pairs.forEach(pair => {
        select.add(new Option(pair, pair));
    });

    if ([...select.options].some(x => x.value === old)) {
        select.value = old;
    }

    currentPairs = key;
}

function render(data) {
    running = !!data.running;

    $("connection").textContent = data.connection + " · M1";
    $("dot").className =
        "dot" + (data.connection === "CONNECTED" ? " on" : "");

    $("toggle").textContent =
        running ? "PAUSE SCAN" : "RESUME SCAN";

    $("message").textContent = data.message || "Waiting";

    const values = {
        pairs: data.pair_count,
        scanned: data.scanned,
        ready: data.ready,
        cycles: data.scan_count,
        candles: data.candles,
        ticks: data.ticks,
        up: data.call_count,
        down: data.put_count
    };

    Object.entries(values).forEach(([key, value]) => {
        $(key).textContent = value ?? 0;
    });

    $("families").textContent =
        data.sensor_count + " sensor tests · " +
        (data.families || []).length + " families";

    $("telegram").textContent =
        "Telegram: " +
        (data.telegram_ready ? "CONFIGURED" : "NOT CONFIGURED");

    $("error").textContent = data.error || "No errors reported.";

    updatePairs(data.pairs || []);

    const signals = data.signals || [];
    const selected = $("pair").value;

    const chosen = selected === "ALL"
        ? (signals[0] || null)
        : signals.find(x => x.pair === selected) || null;

    renderSignal(chosen);
    updateTable("signals", signals);
    updateTable("history", data.history || [], true);

    const chartPair = selected === "ALL"
        ? (signals[0] ? signals[0].pair : "")
        : selected;

    if (chartPair && chartPair !== lastChartPair) {
        lastChartPair = chartPair;
        loadChart(chartPair);
    }
}

async function refresh() {
    try {
        const pair = $("pair").value;
        const data = await api(
            "/api/state?pair=" + encodeURIComponent(pair)
        );
        window.lastBusy = !!data.busy;
        render(data);
    } catch (error) {
        $("connection").textContent = "API ERROR";
        $("error").textContent = String(error);
    }
}

async function generate() {
    if (requestBusy) return;

    requestBusy = true;
    $("generate").disabled = true;
    $("generate").textContent = "SCANNING...";

    try {
        const result = await api("/api/generate", "POST");
        $("message").textContent =
            result.message || "Scan requested";

        await refresh();

        // Keep checking until scan completes or timeout.
        for (let i = 0; i < 30; i++) {
            await new Promise(resolve => setTimeout(resolve, 500));
            await refresh();
            if (!window.lastBusy) break;
        }
    } catch (error) {
        $("error").textContent = String(error);
    } finally {
        requestBusy = false;
        $("generate").disabled = false;
        $("generate").textContent = "⭐ START / GENERATE";
    }
}

async function toggleRun() {
    try {
        await api(
            running ? "/api/stop" : "/api/start",
            "POST"
        );
        await refresh();
    } catch (error) {
        $("error").textContent = String(error);
    }
}

async function loadChart(pair) {
    $("chartpair").textContent = pair || "NO PAIR";
    if (!pair) {
        drawChart([]);
        return;
    }

    try {
        const data = await api(
            "/api/candles?pair=" +
            encodeURIComponent(pair) +
            "&limit=70"
        );
        drawChart(data.candles || []);
    } catch (error) {
        drawChart([]);
    }
}

function drawChart(rows) {
    const canvas = $("chart");
    const context = canvas.getContext("2d");
    const rect = canvas.getBoundingClientRect();

    const width = Math.max(280, rect.width);
    const height = Math.max(150, rect.height);
    const ratio = window.devicePixelRatio || 1;

    canvas.width = width * ratio;
    canvas.height = height * ratio;

    context.setTransform(ratio, 0, 0, ratio, 0, 0);
    context.clearRect(0, 0, width, height);

    const data = rows
        .filter(x => Array.isArray(x) && x.length >= 5)
        .slice(-65);

    if (!data.length) {
        context.fillStyle = "#91a6c1";
        context.font = "12px Arial";
        context.fillText("Waiting for candles...", 12, 30);
        return;
    }

    const high = Math.max(...data.map(x => Number(x[3])));
    const low = Math.min(...data.map(x => Number(x[4])));
    const span = high - low || 1;

    const top = 12;
    const bottom = height - 15;
    const step = (width - 16) / data.length;

    for (let i = 0; i < 4; i++) {
        const y = top + (bottom - top) * i / 3;
        context.strokeStyle = "#20334c";
        context.beginPath();
        context.moveTo(8, y);
        context.lineTo(width - 8, y);
        context.stroke();
    }

    data.forEach((item, index) => {
        const x = 8 + index * step + step / 2;
        const y = value =>
            bottom - (Number(value) - low) / span * (bottom - top);

        const open = y(item[1]);
        const close = y(item[2]);
        const up = Number(item[2]) >= Number(item[1]);

        context.strokeStyle = up ? "#19e6a3" : "#ff557f";
        context.fillStyle = context.strokeStyle;

        context.beginPath();
        context.moveTo(x, y(item[3]));
        context.lineTo(x, y(item[4]));
        context.stroke();

        context.fillRect(
            x - Math.max(1, step * 0.27),
            Math.min(open, close),
            Math.max(2, step * 0.54),
            Math.max(2, Math.abs(close - open))
        );
    });
}

$("generate").addEventListener("click", generate);
$("toggle").addEventListener("click", toggleRun);

$("pair").addEventListener("change", () => {
    lastChartPair = "";
    refresh();

    const pair = $("pair").value;
    if (pair !== "ALL") {
        lastChartPair = pair;
        loadChart(pair);
    } else {
        drawChart([]);
        $("chartpair").textContent = "SELECT PAIR";
    }
});

window.addEventListener("resize", () => {
    const pair = $("pair").value;
    if (pair !== "ALL") loadChart(pair);
});

refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>"""


# ---------------- HTTP ----------------

class Handler(BaseHTTPRequestHandler):

    def send_data(
        self,
        data,
        content_type="application/json; charset=utf-8",
        status=200,
    ):
        if isinstance(data, str):
            body = data.encode("utf-8")
        else:
            body = json.dumps(
                data,
                ensure_ascii=False,
                default=str,
            ).encode("utf-8")

        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()

        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        parsed = urlparse(self.path)

        if parsed.path in ("/", "/index.html"):
            return self.send_data(
                HTML,
                "text/html; charset=utf-8",
            )

        if parsed.path == "/health":
            return self.send_data({
                "ok": True,
                "engine": "100-sensor-adaptive",
                "timeframe": "M1",
            })

        if parsed.path == "/api/state":
            selected = parse_qs(parsed.query).get(
                "pair", ["ALL"]
            )[0]
            return self.send_data(bot.state(selected))

        if parsed.path == "/api/candles":
            query = parse_qs(parsed.query)
            pair = query.get("pair", [""])[0]

            try:
                limit = max(
                    10,
                    min(200, safe_int(
                        query.get("limit", ["80"])[0],
                        80
                    )),
                )
            except Exception:
                limit = 80

            if not pair or pair == "ALL":
                return self.send_data({"candles": []})

            return self.send_data({
                "pair": pair,
                "period": PERIOD,
                "candles": bot.get_candles(pair, limit),
            })

        self.send_error(404)

    def do_POST(self):
        path = urlparse(self.path).path

        if path in ("/api/start", "/api/generate"):
            bot.running = True
            started = bot.trigger_scan()

            return self.send_data({
                "ok": True,
                "started": started,
                "busy": not started,
                "message": (
                    "Scan started"
                    if started
                    else "Scan already running — waiting for result"
                ),
            })

        if path == "/api/stop":
            bot.running = False
            bot.request_scan.clear()

            return self.send_data({
                "ok": True,
                "running": False,
            })

        if path == "/api/telegram-test":
            try:
                if not telegram_ready():
                    return self.send_data({
                        "ok": False,
                        "error": "Telegram not configured",
                    }, status=400)

                return self.send_data({
                    "ok": bool(send_test())
                })

            except Exception as exc:
                return self.send_data({
                    "ok": False,
                    "error": str(exc),
                }, status=500)

        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


# ---------------- MAIN ----------------

def main():
    threading.Thread(
        target=bot.feed_loop,
        daemon=True,
        name="market-feed",
    ).start()

    threading.Thread(
        target=bot.scan_loop,
        daemon=True,
        name="scanner-loop",
    ).start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        Handler,
    )

    print(
        "QUOTEX 100 AI ULTRA RUNNING ON PORT",
        PORT,
        flush=True,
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