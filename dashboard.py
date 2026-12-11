#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA — Instant Scan Dashboard
Live OTC M1 analysis only.
No auto trading. No guaranteed profit.
"""

import os
import json
import time
import threading
import traceback

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from candle_store import CandleStore, MultiFeed
from scan import scan_all, SENSOR_COUNT, FAMILIES
from telegram_bot import telegram_ready, send_signal, send_test


HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 30


def percent(value):
    try:
        n = float(value or 0)
        if n <= 1:
            n *= 100
        return round(max(0, min(100, n)), 1)
    except (TypeError, ValueError):
        return 0


def store_number(store, name):
    try:
        value = getattr(store, name, 0)
        if callable(value):
            value = value()
        return value or 0
    except Exception:
        return 0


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
        self.latest = {}
        self.history = deque(maxlen=150)

        self.last_scan = 0
        self.scan_count = 0

        self.lock = threading.RLock()
        self.feed_lock = threading.Lock()
        self.scan_lock = threading.Lock()

        self.request_scan = threading.Event()
        self.sent_alerts = set()

    # ---------------- FEED ----------------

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
            return False

        self.busy = True

        try:
            report = scan_all(
                self.store,
                periods=[PERIOD],
                engine="adaptive",
                top=300,
                include_neutral=True,
            )

            if not isinstance(report, dict):
                raise RuntimeError("Invalid scanner response")

            rows = report.get("results")

            if not isinstance(rows, list):
                rows = report.get("signals", [])

            if not isinstance(rows, list):
                rows = []

            now = time.time()

            with self.lock:
                self.report = report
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

                    preview = bool(row.get("preview"))

                    status = str(
                        row.get("status")
                        or (
                            "PREVIEW" if preview
                            else "CONFIRMED" if direction != "WAIT"
                            else "WAIT"
                        )
                    ).upper()

                    action = (
                        "CALL" if direction == "UP"
                        else "PUT" if direction == "DOWN"
                        else "NEUTRAL"
                    )

                    item = {
                        "pair": pair,
                        "asset": pair,
                        "direction": direction,
                        "signal": action,
                        "action": action,

                        "confidence": percent(
                            row.get("confidence")
                        ),

                        "agreement": percent(
                            row.get("agreement")
                        ),

                        "ready_sensors": row.get(
                            "ready_sensors",
                            row.get("ready_engines", 0)
                        ),

                        "total_sensors": row.get(
                            "total_sensors",
                            row.get("total_engines", SENSOR_COUNT)
                        ),

                        "candles": row.get("candles", 0),
                        "status": status,
                        "preview": preview,

                        "entry_at": row.get("entry_at"),
                        "entry_close": row.get("entry_close"),

                        "note": str(
                            row.get("note")
                            or row.get("reason")
                            or ""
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
                        new_key = (
                            pair,
                            str(item["entry_at"]),
                            direction,
                        )

                        old_key = (
                            pair,
                            str(previous.get("entry_at")),
                            previous.get("direction"),
                        ) if previous else None

                        if new_key != old_key:
                            self.history.appendleft(dict(item))

                        if (
                            status == "CONFIRMED"
                            and not preview
                            and new_key not in self.sent_alerts
                        ):
                            self.sent_alerts.add(new_key)

                            try:
                                send_signal(row)
                            except Exception as exc:
                                print(
                                    "TELEGRAM ERROR:",
                                    repr(exc),
                                    flush=True,
                                )

                if len(self.sent_alerts) > 5000:
                    self.sent_alerts = set(
                        list(self.sent_alerts)[-2500:]
                    )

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
                "SCANNED", report.get("scanned", 0),
                "READY", report.get("ready", 0),
                "UP", report.get("call_count", 0),
                "DOWN", report.get("put_count", 0),
                flush=True,
            )

            return True

        except Exception:
            self.error = traceback.format_exc()
            print("SCAN ERROR:", self.error, flush=True)
            return False

        finally:
            self.busy = False
            self.scan_lock.release()

    def trigger_scan(self):
        """
        Start an immediate scan in a separate thread.
        Never run two scanner jobs simultaneously.
        """
        if self.scan_lock.locked():
            self.request_scan.set()
            return False

        threading.Thread(
            target=self.scan_once,
            daemon=True,
            name="instant-signal-scan",
        ).start()

        return True

    def scan_loop(self):
        while True:
            self.request_scan.wait(SCAN_INTERVAL)
            self.request_scan.clear()

            if self.running:
                self.scan_once()

    # ---------------- STATE ----------------

    def state(self, selected="ALL"):
        with self.lock:
            feed = self.feed
            assets = list(self.assets)
            report = dict(self.report)
            latest = [
                dict(x) for x in self.latest.values()
            ]
            history = list(self.history)

            running = self.running
            busy = self.busy
            error = self.error
            scan_count = self.scan_count
            last_scan = self.last_scan

        status = {}

        if feed:
            try:
                status = feed.status() or {}
            except Exception:
                pass

        selected = selected or "ALL"

        matching = [
            x for x in latest
            if selected == "ALL" or x["pair"] == selected
        ]

        signals = [
            x for x in matching
            if x["direction"] in ("UP", "DOWN")
        ]

        signals.sort(
            key=lambda x: (
                x["status"] == "CONFIRMED",
                x["confidence"],
                x["agreement"],
            ),
            reverse=True,
        )

        confirmed = [
            x for x in signals
            if x["status"] == "CONFIRMED"
        ]

        previews = [
            x for x in signals
            if x["status"] == "PREVIEW"
        ]

        if confirmed:
            message = (
                str(len(confirmed))
                + " confirmed setup(s) available"
            )
        elif previews:
            message = (
                str(len(previews))
                + " preliminary preview(s)"
            )
        elif busy:
            message = "ANALYZING AVAILABLE M1 CANDLES..."
        elif not report.get("scanned"):
            message = "WAIT — COLLECTING MARKET CANDLES"
        else:
            message = "WAIT — NO STRONG SETUP"

        try:
            tg_ready = bool(telegram_ready())
        except Exception:
            tg_ready = False

        return {
            "running": running,
            "busy": busy,

            "connection": (
                "CONNECTED" if status.get("connected")
                else "ERROR" if error
                else "STARTING"
            ),

            "timeframe": "M1",
            "engine": "100-SENSOR ADAPTIVE HYBRID",
            "sensor_count": SENSOR_COUNT,
            "families": list(FAMILIES),

            "pairs": assets,
            "pair_count": len(assets),

            "candles": store_number(self.store, "total"),

            "ticks": (
                status.get("ticks")
                or store_number(self.store, "tick_total")
            ),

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
                x for x in history
                if selected == "ALL" or x["pair"] == selected
            ],

            "message": message,
            "scan_count": scan_count,
            "last_scan": last_scan,
            "telegram_ready": tg_ready,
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


# ---------------- DASHBOARD HTML ----------------

HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#070b16">
<title>QUOTEX 100 AI ULTRA</title>

<style>
:root{
--bg:#070b16;
--panel:#101b2d;
--line:#263a56;
--muted:#91a6c1;
--cyan:#43dcf5;
--green:#19e6a3;
--red:#ff557f;
--gold:#ffd078
}
*{box-sizing:border-box}
body{
margin:0;padding:14px;
background:radial-gradient(ellipse at 50% -15%,#1a3a56,#070b16 60%);
color:#f4f8ff;
font-family:system-ui,Arial,sans-serif
}
main{max-width:1000px;margin:auto}
header{text-align:center;padding:20px 5px}
.brand{font-size:10px;letter-spacing:4px;color:var(--cyan);font-weight:900}
h1{font-size:clamp(30px,8vw,46px);margin:8px 0}
.sub{font-size:10px;letter-spacing:2px;color:var(--muted)}
.pill{display:inline-flex;gap:8px;align-items:center;border:1px solid var(--line);border-radius:30px;padding:9px 14px;margin-top:12px;font-size:11px}
.dot{width:8px;height:8px;border-radius:50%;background:var(--gold)}
.dot.on{background:var(--green);box-shadow:0 0 12px var(--green)}
.grid{display:grid;grid-template-columns:1fr;gap:12px}
.panel{background:linear-gradient(145deg,#14233aee,#0c1729f5);border:1px solid var(--line);border-radius:18px;padding:15px;margin-bottom:12px}
.heading{font-size:11px;font-weight:900;letter-spacing:1.4px;color:#c0d0e5;margin-bottom:13px}
.controls{display:grid;grid-template-columns:1fr 1fr;gap:9px}
select,button{width:100%;min-height:48px;border-radius:12px;border:1px solid #355171;background:#152942;color:white;padding:11px;font-size:13px}
select{grid-column:1/-1}
button{border:0;background:linear-gradient(105deg,#087fa7,#4b55d6);font-weight:900}
button.alt{background:#1b2c45;border:1px solid #3b5574}
button:disabled{opacity:.5}
.signal{min-height:235px;border:1px solid #40516b;border-radius:18px;background:#111d30;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:15px}
.signal.up{border-color:var(--green);background:radial-gradient(circle at 50% 15%,#145c49,#102a30 76%)}
.signal.down{border-color:var(--red);background:radial-gradient(circle at 50% 15%,#68243e,#2b182d 76%)}
.signal.preview{border-style:dashed}
.eyebrow{font-size:10px;letter-spacing:3px;color:#d4deed}
.direction{font-size:clamp(68px,19vw,108px);font-weight:1000;line-height:1;margin:7px 0}
.up .direction{color:#8dffd4}
.down .direction{color:#ffadc4}
.callput{font-size:17px;letter-spacing:4px;font-weight:900}
.pairname{font-size:13px;margin-top:12px}
.note{font-size:10px;color:#c4d0e0;margin-top:8px;line-height:1.5}
.metrics{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:11px}
.metric{padding:12px;background:#0a1526;border:1px solid #223650;border-radius:12px}
.metric span{display:block;color:var(--muted);font-size:9px;letter-spacing:1px}
.metric b{display:block;font-size:21px;margin-top:4px}
.scoreline{display:flex;align-items:center;gap:13px;margin-top:12px}
.ring{width:72px;height:72px;border-radius:50%;display:grid;place-items:center;background:conic-gradient(var(--cyan) calc(var(--score)*1%),#293a50 0);position:relative;flex:none}
.ring:before{content:"";position:absolute;inset:6px;background:#111d30;border-radius:50%}
.ring b{position:relative;font-size:16px}
.muted{font-size:10px;line-height:1.6;color:var(--muted)}
.chartbox{height:205px;position:relative}
canvas{width:100%;height:100%;display:block}
.chartempty{position:absolute;inset:0;display:grid;place-items:center;color:var(--muted);font-size:11px}
.tablewrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;min-width:390px;font-size:11px}
td,th{text-align:left;padding:10px 7px;border-bottom:1px solid #22344d}
th{color:var(--muted);font-size:9px;letter-spacing:1px}
.uptext{color:var(--green)}
.downtext{color:var(--red)}
.previewtext{color:var(--gold)}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:130px;overflow:auto;font-size:10px;color:#ffb6c4;background:#0a1220;padding:10px;border-radius:10px}
footer{text-align:center;color:#70849f;font-size:9px;padding:18px}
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
<div class="sub">100 SENSOR HYBRID · LIVE OTC · M1</div>
<div class="pill">
<i class="dot" id="dot"></i>
<span id="connection">CONNECTING</span>
</div>
</header>

<div class="grid two">

<section class="panel">
<div class="heading">01 / MARKET CONTROL</div>
<div class="controls">
<select id="pair">
<option value="ALL">ALL OTC PAIRS</option>
</select>
<button id="generate">⚡ GENERATE SIGNAL</button>
<button class="alt" id="toggle">PAUSE SCAN</button>
</div>
<p class="muted" id="message">Connecting to market...</p>

<div class="metrics">
<div class="metric"><span>OTC ASSETS</span><b id="pairs">0</b></div>
<div class="metric"><span>SCANNED</span><b id="scanned">0</b></div>
<div class="metric"><span>READY</span><b id="ready">0</b></div>
<div class="metric"><span>SCAN CYCLES</span><b id="cycles">0</b></div>
</div>
</section>

<section class="panel">
<div class="heading">02 / LIVE SIGNAL</div>
<div class="signal" id="signal">
<div class="eyebrow" id="signalstatus">CURRENT MARKET DECISION</div>
<div class="direction" id="direction">WAIT</div>
<div class="callput" id="callput">NO SETUP</div>
<div class="pairname" id="signalpair">Choose an OTC pair</div>
<div class="note" id="signalnote">Waiting for candle analysis</div>
</div>

<div class="scoreline">
<div class="ring" id="ring" style="--score:0">
<b id="score">--</b>
</div>
<div>
<b>CONSENSUS SCORE</b>
<div class="muted">Analysis score, not win probability.</div>
<div class="muted" id="agreement">Sensor agreement: --</div>
</div>
</div>
</section>
</div>

<section class="panel">
<div class="heading">03 / M1 CANDLE CHART — <span id="chartpair">NO PAIR</span></div>
<div class="chartbox">
<canvas id="chart"></canvas>
<div class="chartempty" id="chartempty">Select a pair to load candles</div>
</div>
<p class="muted">Chart is contextual only. Signals use stored candle data.</p>
</section>

<section class="panel">
<div class="heading">04 / ENGINE STATUS</div>
<div class="metrics">
<div class="metric"><span>SAVED CANDLES</span><b id="candles">0</b></div>
<div class="metric"><span>LIVE TICKS</span><b id="ticks">0</b></div>
<div class="metric"><span>UP SETUPS</span><b class="uptext" id="up">0</b></div>
<div class="metric"><span>DOWN SETUPS</span><b class="downtext" id="down">0</b></div>
</div>
<p class="muted" id="families">100 parameterized sensors</p>
</section>

<section class="panel">
<div class="heading">05 / SIGNAL LIST</div>
<div class="tablewrap">
<table>
<thead><tr>
<th>ASSET</th><th>DIRECTION</th><th>STATUS</th><th>SCORE</th><th>AGREEMENT</th>
</tr></thead>
<tbody id="signals">
<tr><td colspan="5">Waiting for scanner...</td></tr>
</tbody>
</table>
</div>
</section>

<section class="panel">
<div class="heading">06 / SIGNAL HISTORY</div>
<div class="tablewrap">
<table>
<thead><tr>
<th>TIME</th><th>ASSET</th><th>DIRECTION</th><th>STATUS</th><th>SCORE</th>
</tr></thead>
<tbody id="history">
<tr><td colspan="5">No signals yet</td></tr>
</tbody>
</table>
</div>
</section>

<section class="panel">
<div class="heading">07 / SYSTEM DIAGNOSTICS</div>
<div class="muted" id="telegram">Telegram: checking...</div>
<pre id="error">No errors reported.</pre>
<p class="muted">
Signal-only. No automatic trading. No guaranteed accuracy or profit.
100 sensors are parameterized technical tests, not 100 independent AI models.
PREVIEW signals are preliminary and should not be treated as confirmed.
</p>
</section>

<footer>QX QUANT · ANALYSIS ONLY · NO AUTO TRADING</footer>
</main>

<script>
const $ = id => document.getElementById(id);

let running = true;
let pairKey = "";
let lastChart = "";
let loading = false;

async function post(url) {
    const response = await fetch(url, {
        method: "POST",
        cache: "no-store"
    });

    const data = await response.json().catch(() => ({}));

    if (!response.ok) {
        throw Error(data.error || "HTTP " + response.status);
    }

    return data;
}

function waitSignal(message) {
    $("signal").className = "signal";
    $("signalstatus").textContent = "CURRENT MARKET DECISION";
    $("direction").textContent = "WAIT";
    $("callput").textContent = "NO STRONG SETUP";
    $("signalpair").textContent = message || "No strong setup";
    $("signalnote").textContent = "No forced prediction";
    $("score").textContent = "--";
    $("ring").style.setProperty("--score", 0);
    $("agreement").textContent = "Sensor agreement: --";
}

function emptyTable(id, message, columns) {
    const body = $(id);
    body.replaceChildren();

    const row = body.insertRow();
    const cell = row.insertCell();

    cell.colSpan = columns;
    cell.textContent = message;
}

async function generate() {
    const button = $("generate");

    if (loading) return;

    loading = true;
    button.disabled = true;
    button.textContent = "ANALYZING...";

    $("message").textContent =
        "Instant scan requested — analyzing available M1 candles.";

    try {
        const result = await post("/api/generate");

        if (result.started) {
            $("signalstatus").textContent = "SCANNING MARKET";
            $("direction").textContent = "...";
            $("callput").textContent = "PLEASE WAIT";
            $("signalnote").textContent = "Reading available M1 data";
        }

        await load();

        // Refresh quickly while the scanner completes.
        for (let i = 0; i < 8; i++) {
            await new Promise(resolve => setTimeout(resolve, 400));
            await load();

            if (!latestBusy()) break;
        }

    } catch (error) {
        $("message").textContent = String(error);
    } finally {
        loading = false;
        button.disabled = false;
        button.textContent = "⚡ GENERATE SIGNAL";
    }
}

function latestBusy() {
    return window.lastDashboardState &&
        window.lastDashboardState.busy;
}

async function toggleRun() {
    try {
        await post(
            running ? "/api/stop" : "/api/start"
        );
        await load();
    } catch (error) {
        $("error").textContent = String(error);
    }
}

function render(d) {
    window.lastDashboardState = d;

    const connected = d.connection === "CONNECTED";

    $("connection").textContent =
        (d.connection || "UNKNOWN") + " · M1";

    $("dot").className =
        "dot" + (connected ? " on" : "");

    running = !!d.running;

    $("toggle").textContent =
        running ? "PAUSE SCAN" : "RESUME SCAN";

    const values = {
        pairs: d.pair_count,
        candles: d.candles,
        ticks: d.ticks,
        scanned: d.scanned,
        ready: d.ready,
        up: d.call_count,
        down: d.put_count,
        cycles: d.scan_count
    };

    Object.entries(values).forEach(([key, value]) => {
        $(key).textContent = value ?? 0;
    });

    $("message").textContent = d.message || "Waiting";

    $("telegram").textContent =
        "Telegram: " +
        (d.telegram_ready ? "CONFIGURED" : "NOT CONFIGURED");

    $("error").textContent =
        d.error || "No errors reported.";

    $("families").textContent =
        (d.sensor_count || 100) +
        " parameterized sensors · " +
        (d.families || []).length +
        " analysis families";

    const pairs = d.pairs || [];
    const key = pairs.join("|");

    if (key !== pairKey) {
        const select = $("pair");
        const old = select.value;

        select.replaceChildren(
            new Option("ALL OTC PAIRS", "ALL")
        );

        pairs.forEach(pair => {
            select.add(new Option(pair, pair));
        });

        if ([...select.options].some(x => x.value === old)) {
            select.value = old;
        }

        pairKey = key;
    }

    const rows = d.signals || [];
    const best = rows[0];

    if (best) {
        const isUp = best.direction === "UP";
        const isPreview = best.status === "PREVIEW";
        const score = Math.round(best.confidence || 0);

        $("signal").className =
            "signal " +
            (isUp ? "up" : "down") +
            (isPreview ? " preview" : "");

        $("signalstatus").textContent =
            best.status || "SIGNAL";

        $("direction").textContent =
            best.direction;

        $("callput").textContent =
            isUp ? "CALL / UP" : "PUT / DOWN";

        $("signalpair").textContent =
            best.pair;

        $("signalnote").textContent =
            (best.note || "") +
            (isPreview ? " · PRELIMINARY" : "");

        $("score").textContent = score + "%";

        $("ring").style.setProperty("--score", score);

        $("agreement").textContent =
            "Agreement: " +
            (best.agreement ?? 0) +
            "% · active sensors: " +
            (best.ready_sensors ?? "--");
    } else {
        waitSignal(d.message);
    }

    const body = $("signals");
    body.replaceChildren();

    if (!rows.length) {
        emptyTable(
            "signals",
            "No directional setup — WAIT",
            5
        );
    } else {
        rows.forEach(item => {
            const row = body.insertRow();

            const values = [
                item.pair,
                item.direction,
                item.status || "WAIT",
                (item.confidence ?? 0) + "%",
                (item.agreement ?? 0) + "%"
            ];

            values.forEach((value, index) => {
                const cell = row.insertCell();
                cell.textContent = value;

                if (index === 1) {
                    cell.className =
                        item.direction === "UP"
                            ? "uptext"
                            : "downtext";
                }

                if (index === 2 && item.status === "PREVIEW") {
                    cell.className = "previewtext";
                }
            });
        });
    }

    const history = $("history");
    history.replaceChildren();

    const historyRows = d.history || [];

    if (!historyRows.length) {
        emptyTable("history", "No signals yet", 5);
    } else {
        historyRows.slice(0, 30).forEach(item => {
            const row = history.insertRow();

            const timeText = item.time
                ? new Date(item.time * 1000).toLocaleTimeString()
                : "--";

            const values = [
                timeText,
                item.pair,
                item.direction,
                item.status || "--",
                (item.confidence ?? 0) + "%"
            ];

            values.forEach((value, index) => {
                const cell = row.insertCell();
                cell.textContent = value;

                if (index === 2) {
                    cell.className =
                        item.direction === "UP"
                            ? "uptext"
                            : "downtext";
                }

                if (index === 3 && item.status === "PREVIEW") {
                    cell.className = "previewtext";
                }
            });
        });
    }

    const selected = $("pair").value;
    const chartPair =
        selected === "ALL"
            ? (best ? best.pair : "")
            : selected;

    if (chartPair && chartPair !== lastChart) {
        lastChart = chartPair;
        loadChart(chartPair);
    }
}

async function load() {
    try {
        const pair = $("pair").value;

        const response = await fetch(
            "/api/state?pair=" + encodeURIComponent(pair),
            {cache: "no-store"}
        );

        if (!response.ok) {
            throw Error("API HTTP " + response.status);
        }

        render(await response.json());

    } catch (error) {
        $("connection").textContent = "CONNECTION ERROR";
        $("error").textContent = String(error);
    }
}

async function loadChart(pair) {
    $("chartpair").textContent = pair || "NO PAIR";

    if (!pair || pair === "ALL") {
        return;
    }

    try {
        const response = await fetch(
            "/api/candles?pair=" +
            encodeURIComponent(pair) +
            "&limit=70",
            {cache: "no-store"}
        );

        const data = await response.json();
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
        $("chartempty").style.display = "grid";
        return;
    }

    $("chartempty").style.display = "none";

    const high = Math.max(...data.map(x => +x[3]));
    const low = Math.min(...data.map(x => +x[4]));
    const span = high - low || 1;

    const top = 12;
    const bottom = height - 20;
    const left = 8;
    const right = width - 8;

    context.strokeStyle = "#20334c";

    for (let i = 0; i < 4; i++) {
        const y = top + (bottom - top) * i / 3;
        context.beginPath();
        context.moveTo(left, y);
        context.lineTo(right, y);
        context.stroke();
    }

    const step = (right - left) / data.length;
    const candleWidth = Math.max(2, step * 0.56);

    data.forEach((item, index) => {
        const x = left + index * step + step / 2;

        const y = value =>
            bottom - (+value - low) / span * (bottom - top);

        const open = y(item[1]);
        const close = y(item[2]);
        const up = +item[2] >= +item[1];

        context.strokeStyle = up ? "#19e6a3" : "#ff557f";
        context.fillStyle = context.strokeStyle;

        context.beginPath();
        context.moveTo(x, y(item[3]));
        context.lineTo(x, y(item[4]));
        context.stroke();

        context.fillRect(
            x - candleWidth / 2,
            Math.min(open, close),
            candleWidth,
            Math.max(2, Math.abs(close - open))
        );
    });

    context.fillStyle = "#91a6c1";
    context.font = "10px Arial";
    context.fillText(high.toFixed(5), left, 10);
    context.fillText(low.toFixed(5), left, height - 4);
}

$("generate").addEventListener("click", generate);
$("toggle").addEventListener("click", toggleRun);

$("pair").addEventListener("change", () => {
    lastChart = "";

    const pair = $("pair").value;

    load();

    if (pair !== "ALL") {
        lastChart = pair;
        loadChart(pair);
    } else {
        $("chartempty").style.display = "grid";
        $("chartpair").textContent = "ALL PAIRS";
        waitSignal("Choose an OTC pair");
    }
});

window.addEventListener("resize", () => {
    if ($("pair").value !== "ALL") {
        loadChart($("pair").value);
    }
});

load();
setInterval(load, 1000);
</script>
</body>
</html>"""


# ---------------- HTTP SERVER ----------------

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
                "engine": "100-sensor-adaptive-hybrid",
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
                    min(
                        200,
                        int(query.get("limit", ["80"])[0]),
                    ),
                )
            except (ValueError, TypeError):
                limit = 80

            if not pair or pair == "ALL":
                return self.send_data({"candles": []})

            candles = bot.candles(pair, limit)

            return self.send_data({
                "pair": pair,
                "period": PERIOD,
                "candles": candles,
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
                    "Instant scan started"
                    if started
                    else "Scan already running"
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
                    return self.send_data(
                        {
                            "ok": False,
                            "error": "Telegram not configured",
                        },
                        status=400,
                    )

                return self.send_data({
                    "ok": bool(send_test()),
                })

            except Exception as exc:
                return self.send_data(
                    {"ok": False, "error": str(exc)},
                    status=500,
                )

        self.send_error(404)

    def log_message(self, fmt, *args):
        print("[HTTP]", fmt % args, flush=True)


# ---------------- START ----------------

def main():
    threading.Thread(
        target=bot.feed_loop,
        daemon=True,
        name="market-feed",
    ).start()

    threading.Thread(
        target=bot.scan_loop,
        daemon=True,
        name="adaptive-scanner",
    ).start()

    server = ThreadingHTTPServer(
        (HOST, PORT),
        Handler,
    )

    print(
        "QUOTEX 100 AI ULTRA DASHBOARD STARTED:",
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