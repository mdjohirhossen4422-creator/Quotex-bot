#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import logging
import threading

from collections import deque
from flask import Flask, jsonify, render_template_string

from candle_store import CandleStore, MultiFeed, TARGET_PAIRS
from scan import scan_all


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)

log = logging.getLogger("QXDashboard")

PORT = int(os.getenv("PORT", "10000"))
PERIOD = 60
SCAN_INTERVAL = 5
FEED_RETRY = 15

app = Flask(__name__)

store = CandleStore()
feed = MultiFeed(
    assets=TARGET_PAIRS,
    periods=[PERIOD],
    verbose=True
)

lock = threading.RLock()

state = {
    "connection": "STARTING",
    "engine": "QX QUANT 100 CHECK HYBRID",
    "timeframe": "M1",
    "sensor_count": 100,
    "pair_count": len(TARGET_PAIRS),
    "candles": 0,
    "ticks": 0,
    "scanned": 0,
    "ready": 0,
    "waiting": 0,
    "up_count": 0,
    "down_count": 0,
    "latest": [],
    "history": deque(maxlen=150),
    "last_scan": 0,
    "last_error": None,
    "started": int(time.time())
}


def update_feed_status():
    try:
        info = feed.status()

        with lock:
            state["connection"] = (
                "CONNECTED" if info.get("connected")
                else "DISCONNECTED"
            )
            state["ticks"] = info.get("ticks_received", 0)
            state["candles"] = store.count()
            state["last_error"] = info.get("last_error")

    except Exception as exc:
        with lock:
            state["connection"] = "ERROR"
            state["last_error"] = str(exc)


def scanner_loop():
    while True:
        try:
            update_feed_status()

            results = scan_all(
                assets=TARGET_PAIRS,
                feed=store,
                engine="hybrid",
                top=100,
                include_neutral=True,
                period=PERIOD
            )

            ready = [
                item for item in results
                if item.get("status") == "PREVIEW"
            ]

            waiting = [
                item for item in results
                if item.get("status") != "PREVIEW"
            ]

            with lock:
                state["latest"] = results
                state["scanned"] = len(results)
                state["ready"] = len(ready)
                state["waiting"] = len(waiting)
                state["up_count"] = sum(
                    1 for x in ready
                    if x.get("signal") == "UP"
                )
                state["down_count"] = sum(
                    1 for x in ready
                    if x.get("signal") == "DOWN"
                )
                state["candles"] = store.count()
                state["ticks"] = store.total_ticks()
                state["last_scan"] = int(time.time())

                for item in ready:
                    record = dict(item)
                    record["recorded_at"] = int(time.time())

                    # Avoid duplicate history entries for the same
                    # pair and direction in the same candle.
                    candle_key = (
                        item.get("pair"),
                        item.get("signal"),
                        item.get("timestamp")
                    )

                    exists = any(
                        (
                            old.get("pair"),
                            old.get("signal"),
                            old.get("timestamp")
                        ) == candle_key
                        for old in state["history"]
                    )

                    if not exists:
                        state["history"].appendleft(record)

            log.info(
                "SCAN complete pairs=%s ready=%s waiting=%s candles=%s ticks=%s",
                len(results),
                len(ready),
                len(waiting),
                store.count(),
                store.total_ticks()
            )

        except Exception as exc:
            log.exception("Scanner loop failed")

            with lock:
                state["last_error"] = str(exc)

        time.sleep(SCAN_INTERVAL)


def feed_starter():
    while True:
        try:
            if not feed.running:
                log.info("Starting MarketQX feed")
                feed.start(store)

            break

        except Exception as exc:
            log.exception("Feed start failed")

            with lock:
                state["last_error"] = str(exc)
                state["connection"] = "ERROR"

            time.sleep(FEED_RETRY)


@app.route("/")
def home():
    return render_template_string(HTML)


@app.route("/api/state")
def api_state():
    with lock:
        data = dict(state)
        data["latest"] = list(state["latest"])
        data["history"] = list(state["history"])

    data["candles"] = store.count()
    data["ticks"] = store.total_ticks()

    try:
        info = feed.status()
        data["feed"] = info
        data["connection"] = (
            "CONNECTED" if info.get("connected")
            else "DISCONNECTED"
        )
    except Exception as exc:
        data["feed"] = {"error": str(exc)}

    return jsonify(data)


@app.route("/api/scan")
def api_scan():
    try:
        results = scan_all(
            assets=TARGET_PAIRS,
            feed=store,
            engine="hybrid",
            top=100,
            include_neutral=True,
            period=PERIOD
        )

        return jsonify({
            "success": True,
            "results": results
        })

    except Exception as exc:
        log.exception("Manual scan failed")
        return jsonify({
            "success": False,
            "error": str(exc)
        }), 500


@app.route("/api/analyze/<path:pair>")
def api_analyze(pair):
    try:
        from scan import analyze_pair

        result = analyze_pair(pair, store)

        return jsonify(result)

    except Exception as exc:
        return jsonify({
            "pair": pair,
            "status": "ERROR",
            "error": str(exc)
        }), 500


@app.route("/api/health")
def health():
    return jsonify({
        "status": "ok",
        "engine": state["engine"],
        "timeframe": "M1",
        "candles": store.count(),
        "ticks": store.total_ticks(),
        "connection": feed.connected
    })


@app.route("/api/catalog")
def catalog():
    return jsonify({
        "pairs": list(TARGET_PAIRS),
        "timeframes": ["M1"],
        "period": 60
    })


@app.route("/api/journal")
def journal():
    with lock:
        records = list(state["history"])

    return jsonify({
        "count": len(records),
        "history": records
    })


HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QUOTEX 100 AI ULTRA</title>

<style>
*{box-sizing:border-box}
body{
    margin:0;
    background:#07111f;
    color:#f2f6ff;
    font-family:Arial,sans-serif;
}
header{
    padding:20px 14px;
    text-align:center;
    background:#0d1c30;
    border-bottom:1px solid #24364e;
}
h1{
    margin:0;
    font-size:23px;
    color:#55c7ff;
}
.sub{
    color:#9aabc1;
    font-size:12px;
    margin-top:7px;
}
main{
    max-width:750px;
    margin:auto;
    padding:14px;
}
.grid{
    display:grid;
    grid-template-columns:repeat(2,1fr);
    gap:10px;
}
.card{
    background:#102138;
    border:1px solid #263d58;
    border-radius:13px;
    padding:14px;
    margin-bottom:12px;
}
.label{
    font-size:11px;
    color:#9aabc1;
}
.value{
    font-size:22px;
    font-weight:bold;
    margin-top:7px;
}
.signal{
    text-align:center;
    padding:28px 12px;
}
.signal .value{
    font-size:52px;
    letter-spacing:2px;
}
.up{color:#20e59a}
.down{color:#ff6478}
.wait{color:#ffc85a}
button{
    width:100%;
    padding:16px;
    border:0;
    border-radius:10px;
    background:#087ec2;
    color:white;
    font-size:17px;
    font-weight:bold;
    margin-top:10px;
}
button:active{opacity:.8}
table{
    width:100%;
    border-collapse:collapse;
    font-size:12px;
}
td,th{
    padding:10px 5px;
    border-bottom:1px solid #293c54;
    text-align:left;
}
th{color:#9aabc1}
.small{
    font-size:12px;
    color:#a7b8cc;
    line-height:1.6;
}
footer{
    text-align:center;
    padding:20px;
    color:#8194aa;
    font-size:11px;
}
</style>
</head>

<body>
<header>
    <h1>QUOTEX 100 AI ULTRA</h1>
    <div class="sub">QX QUANT • 30 ANALYSIS + 70 CONFIRMATION • M1</div>
</header>

<main>

<div class="grid">
    <div class="card">
        <div class="label">FEED CONNECTION</div>
        <div class="value" id="connection">STARTING</div>
    </div>

    <div class="card">
        <div class="label">ENGINE</div>
        <div class="value" style="font-size:15px">100 CHECK HYBRID</div>
    </div>

    <div class="card">
        <div class="label">REAL TICKS</div>
        <div class="value" id="ticks">0</div>
    </div>

    <div class="card">
        <div class="label">COMPLETED CANDLES</div>
        <div class="value" id="candles">0</div>
    </div>
</div>

<div class="card signal">
    <div class="label">LATEST M1 SIGNAL</div>
    <div class="value wait" id="mainSignal">WAIT</div>
    <div class="small" id="signalInfo">
        Waiting for completed market candles
    </div>
    <button onclick="manualScan()">⭐ START / GENERATE</button>
</div>

<div class="grid">
    <div class="card">
        <div class="label">UP SIGNALS</div>
        <div class="value up" id="upCount">0</div>
    </div>
    <div class="card">
        <div class="label">DOWN SIGNALS</div>
        <div class="value down" id="downCount">0</div>
    </div>
    <div class="card">
        <div class="label">READY PAIRS</div>
        <div class="value" id="ready">0</div>
    </div>
    <div class="card">
        <div class="label">WAITING PAIRS</div>
        <div class="value" id="waiting">0</div>
    </div>
</div>

<div class="card">
    <h3>M1 OTC PAIR SCANNER</h3>
    <table>
        <thead>
        <tr>
            <th>PAIR</th>
            <th>SIGNAL</th>
            <th>CONFIDENCE</th>
            <th>CANDLES</th>
        </tr>
        </thead>
        <tbody id="pairRows">
        <tr><td colspan="4">Loading...</td></tr>
        </tbody>
    </table>
</div>

<div class="card">
    <h3>SIGNAL HISTORY</h3>
    <table>
        <thead>
        <tr>
            <th>PAIR</th>
            <th>SIGNAL</th>
            <th>CONFIDENCE</th>
            <th>TIME</th>
        </tr>
        </thead>
        <tbody id="historyRows">
        <tr><td colspan="4">No signals yet</td></tr>
        </tbody>
    </table>
</div>

<div class="card">
    <h3>ENGINE STATUS</h3>
    <div class="small" id="diagnostics">
        Initializing...
    </div>
</div>

<div class="card">
    <div class="small">
        SIGNAL ONLY • NO AUTO TRADING<br>
        PREVIEW is a preliminary technical signal.<br>
        Confidence is not a guarantee of profit.<br>
        Signals require genuine market data.
    </div>
</div>

</main>

<footer>QX QUANT • M1 OTC SIGNAL DASHBOARD</footer>

<script>
function byId(id){
    return document.getElementById(id);
}

function safe(value){
    return String(value ?? "");
}

function signalClass(signal){
    if(signal === "UP") return "up";
    if(signal === "DOWN") return "down";
    return "wait";
}

function formatTime(value){
    if(!value) return "-";
    return new Date(value * 1000).toLocaleTimeString();
}

async function refresh(){
    try{
        const response = await fetch("/api/state");
        const data = await response.json();

        byId("connection").textContent =
            data.connection || "UNKNOWN";

        byId("ticks").textContent =
            data.ticks ?? 0;

        byId("candles").textContent =
            data.candles ?? 0;

        byId("upCount").textContent =
            data.up_count ?? 0;

        byId("downCount").textContent =
            data.down_count ?? 0;

        byId("ready").textContent =
            data.ready ?? 0;

        byId("waiting").textContent =
            data.waiting ?? 0;

        const results = data.latest || [];

        const active = results.find(
            x => x.status === "PREVIEW"
        );

        if(active){
            const signal = active.signal || "WAIT";

            byId("mainSignal").textContent = signal;
            byId("mainSignal").className =
                "value " + signalClass(signal);

            byId("signalInfo").textContent =
                active.pair + " • " +
                active.confidence + "% confidence • " +
                active.candle_count + " candles";
        }else{
            byId("mainSignal").textContent = "WAIT";
            byId("mainSignal").className = "value wait";

            byId("signalInfo").textContent =
                "Waiting for enough completed candles or confirmation";
        }

        byId("pairRows").innerHTML = results.map(x => {
            const signal = x.signal || "WAIT";

            return `
            <tr>
                <td>${safe(x.pair)}</td>
                <td class="${signalClass(signal)}">${safe(signal)}</td>
                <td>${safe(x.confidence)}%</td>
                <td>${safe(x.candle_count)}</td>
            </tr>`;
        }).join("") || '<tr><td colspan="4">No pairs</td></tr>';

        const history = data.history || [];

        byId("historyRows").innerHTML = history.slice(0,30).map(x => {
            const signal = x.signal || "WAIT";

            return `
            <tr>
                <td>${safe(x.pair)}</td>
                <td class="${signalClass(signal)}">${safe(signal)}</td>
                <td>${safe(x.confidence)}%</td>
                <td>${formatTime(x.recorded_at)}</td>
            </tr>`;
        }).join("") || '<tr><td colspan="4">No signals yet</td></tr>';

        const feed = data.feed || {};

        byId("diagnostics").textContent =
            "Engine: " + safe(data.engine) +
            " | Timeframe: M1" +
            " | Scanned: " + safe(data.scanned) +
            " | Closed candles: " + safe(data.candles) +
            " | Feed ticks: " + safe(data.ticks) +
            " | Last error: " + safe(data.last_error || feed.last_error || "None");

    }catch(error){
        byId("connection").textContent = "ERROR";
        byId("diagnostics").textContent = String(error);
    }
}

async function manualScan(){
    byId("mainSignal").textContent = "SCANNING";
    byId("mainSignal").className = "value wait";

    try{
        await fetch("/api/scan");
        await refresh();
    }catch(error){
        byId("signalInfo").textContent = String(error);
    }
}

refresh();
setInterval(refresh, 3000);
</script>

</body>
</html>
"""


def start_background():
    threading.Thread(
        target=feed_starter,
        name="FeedStarter",
        daemon=True
    ).start()

    threading.Thread(
        target=scanner_loop,
        name="Scanner",
        daemon=True
    ).start()


if __name__ == "__main__":
    start_background()

    log.info("QUOTEX AI SIGNAL DASHBOARD STARTED: %s", PORT)

    app.run(
        host="0.0.0.0",
        port=PORT,
        threaded=True
    )
