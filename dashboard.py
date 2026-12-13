#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX ULTRA AI PRO
OTC M1 Signal Dashboard
30 Scanner + 70 Confirmation
Signal only. No auto trading.
"""

import os
import json
import time
import threading
import traceback

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from candle_store import CandleStore, MultiFeed
import scan


PORT = int(os.environ.get("PORT", "10000"))

store = CandleStore()


class App:

    def __init__(self):
        self.lock = threading.RLock()

        self.feed = None
        self.running = True
        self.busy = False

        self.results = []
        self.meta = {}

        self.error = None
        self.last_scan = 0

        threading.Thread(
            target=self.feed_loop,
            daemon=True
        ).start()

    def feed_loop(self):

        while self.running:

            if self.feed is None:

                try:
                    self.feed = MultiFeed(
                        periods=[60],
                        store=store,
                        wait_instruments=75,
                        verbose=True
                    )

                    self.error = None

                except Exception as e:

                    self.error = str(e)

                    print(
                        "FEED ERROR:",
                        e,
                        flush=True
                    )

                    time.sleep(20)
                    continue

            try:

                status = self.feed.status()

                if not status.get("connected"):

                    try:
                        self.feed.close()
                    except Exception:
                        pass

                    self.feed = None

                    time.sleep(15)

                else:
                    time.sleep(2)

            except Exception as e:

                self.error = str(e)

                try:
                    self.feed.close()
                except Exception:
                    pass

                self.feed = None

                time.sleep(15)

    def trigger(self):

        with self.lock:

            if self.busy:
                return False

            self.busy = True

        threading.Thread(
            target=self.run_scan,
            daemon=True
        ).start()

        return True

    def run_scan(self):

        try:

            if self.feed is None:
                raise RuntimeError(
                    "Market feed is not connected yet"
                )

            if not self.feed.status().get("connected"):
                raise RuntimeError(
                    "Market feed disconnected"
                )

            assets = list(self.feed.assets)

            if not assets:
                raise RuntimeError(
                    "No OTC assets available"
                )

            # IMPORTANT FIX:
            # Scanner needs CandleStore, not MultiFeed.
            data = scan.scan_all(
                assets,
                store,
                top=300,
                include_neutral=True,
                period=60
            )

            with self.lock:

                self.results = data.get("results", [])

                self.meta = {
                    k: v
                    for k, v in data.items()
                    if k != "results"
                }

                self.last_scan = int(time.time())

                self.error = None

            print(
                "SCAN COMPLETE:",
                len(assets),
                "assets",
                "signals:",
                len([
                    x for x in self.results
                    if x.get("direction") in ("UP", "DOWN")
                ]),
                flush=True
            )

        except Exception as e:

            self.error = str(e)

            print(
                "SCAN ERROR:",
                e,
                flush=True
            )

            traceback.print_exc()

        finally:

            with self.lock:
                self.busy = False

    def state(self):

        with self.lock:

            try:

                fs = (
                    self.feed.status()
                    if self.feed
                    else {
                        "connection": "DISCONNECTED",
                        "pairs": 0,
                        "assets": [],
                        "ticks": 0
                    }
                )

            except Exception as e:

                fs = {
                    "connection": "ERROR",
                    "pairs": 0,
                    "assets": [],
                    "ticks": 0,
                    "error": str(e)
                }

            signals = [
                x for x in self.results
                if x.get("direction") in ("UP", "DOWN")
            ]

            return {

                "running": self.running,
                "busy": self.busy,

                "connection": fs.get("connection"),

                "timeframe": "M1",

                "engine": getattr(
                    scan,
                    "ENGINE_NAME",
                    "30+70 ADAPTIVE CONSENSUS"
                ),

                "sensor_count": 100,
                "scanner_count": 30,
                "confirmation_count": 70,

                "pairs": fs.get("pairs", 0),
                "assets": fs.get("assets", []),

                "ticks": fs.get("ticks", 0),

                "candles": store.count(period=60),

                "signal_count": len(signals),
                "signals": signals,

                "results": self.results[:100],

                "scan_meta": self.meta,

                "last_scan": self.last_scan,

                "error": self.error or fs.get("error"),

                "message": (
                    "Technical scores are not win probabilities. "
                    "Signal only. No auto trading."
                )
            }


app = App()


PAGE = r"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">

<title>QUOTEX ULTRA AI PRO</title>

<style>

* {
    box-sizing: border-box;
}

body {
    margin: 0;
    background: #08111f;
    color: #edf4ff;
    font: 15px system-ui;
}

header {
    padding: 18px;
    background: #101d30;
}

h2 {
    margin: 0;
    font-size: 21px;
}

.wrap {
    max-width: 900px;
    margin: auto;
    padding: 12px;
}

.grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 9px;
}

.card {
    background: #111f33;
    border: 1px solid #263c59;
    border-radius: 14px;
    padding: 14px;
    margin: 9px 0;
}

.num {
    font-size: 23px;
    font-weight: 850;
}

.muted {
    color: #9db0c8;
}

.btn {
    width: 100%;
    padding: 17px;
    border: 0;
    border-radius: 13px;
    background: #e8b83e;
    color: #171717;
    font-size: 18px;
    font-weight: 900;
    margin: 10px 0;
}

.btn:disabled {
    opacity: .6;
}

.sig {
    padding: 14px;
    margin: 9px 0;
    border-radius: 12px;
    background: #17283f;
}

.up {
    border-left: 6px solid #20d38a;
}

.down {
    border-left: 6px solid #ff6477;
}

.wait {
    border-left: 6px solid #e8b83e;
}

.big {
    font-size: 25px;
    font-weight: 900;
}

.line {
    display: flex;
    justify-content: space-between;
    gap: 8px;
    flex-wrap: wrap;
}

.pair {
    display: flex;
    justify-content: space-between;
    padding: 9px 0;
    border-bottom: 1px solid #263c59;
}

.error {
    color: #ff9aa4;
    overflow-wrap: anywhere;
}

.list {
    max-height: 420px;
    overflow: auto;
}

</style>
</head>

<body>

<header>
    <h2>QUOTEX ULTRA AI PRO</h2>
    <span class="muted">
        OTC • M1 • 30 SCAN + 70 CONFIRM • SIGNAL ONLY
    </span>
</header>

<div class="wrap">

    <div class="grid">

        <div class="card">
            CONNECTION
            <div class="num" id="conn">...</div>
        </div>

        <div class="card">
            OTC PAIRS
            <div class="num" id="pairs">0</div>
        </div>

        <div class="card">
            LIVE TICKS
            <div class="num" id="ticks">0</div>
        </div>

        <div class="card">
            M1 CANDLES
            <div class="num" id="candles">0</div>
        </div>

    </div>

    <button class="btn" id="start" onclick="startScan()">
        ⭐ START / GENERATE SIGNAL
    </button>

    <div class="card">

        <div class="line">
            <b>LIVE SIGNALS</b>
            <span id="scanstatus" class="muted">Ready</span>
        </div>

        <div id="signals" class="muted">
            Press START to scan.
        </div>

    </div>

    <div class="card">

        <b>ENGINE</b>

        <p class="muted">
            30 market scan checks + 70 confirmation checks.
            Rule-based sensors, not 100 independent AI models.
        </p>

        <div class="grid">

            <div>
                Scanner
                <div class="num">30</div>
            </div>

            <div>
                Confirmation
                <div class="num">70</div>
            </div>

        </div>

        <p class="muted">
            Confidence and agreement are technical scores,
            not guaranteed win rates. No auto trading.
        </p>

    </div>

    <div class="card">

        <b>PAIR SCAN RESULTS</b>

        <div id="pairlist" class="list muted">
            Waiting for data...
        </div>

    </div>

    <div id="error" class="error"></div>

</div>

<script>

const esc = s => String(s ?? "").replace(
    /[&<>"']/g,
    c => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    }[c])
);


async function getState() {

    const response = await fetch(
        "/api/state",
        {cache: "no-store"}
    );

    return await response.json();
}


async function refresh() {

    try {

        const d = await getState();

        for (const [id, value] of [
            ["conn", d.connection],
            ["pairs", d.pairs],
            ["ticks", d.ticks],
            ["candles", d.candles]
        ]) {

            document.getElementById(id).textContent =
                value ?? 0;
        }

        document.getElementById(
            "scanstatus"
        ).textContent = d.busy
            ? "Scanning..."
            : "Signals: " + (d.signal_count || 0);


        document.getElementById(
            "error"
        ).textContent = d.error || "";


        const signals = d.signals || [];

        document.getElementById(
            "signals"
        ).innerHTML = signals.length

            ? signals.slice(0, 25).map(x => `

                <div class="sig ${
                    x.direction === "UP" ? "up" : "down"
                }">

                    <div class="line">

                        <span class="big">
                            ${
                                x.direction === "UP"
                                ? "▲ UP"
                                : "▼ DOWN"
                            }
                        </span>

                        <b>${esc(x.asset)}</b>

                    </div>

                    <div class="line">

                        <span>
                            Confidence ${esc(x.confidence)}%
                        </span>

                        <span>
                            Agreement ${esc(x.agreement)}%
                        </span>

                    </div>

                    <small>
                        Scan ${esc(x.scan_agreement)}%
                        • Confirm ${esc(x.confirm_agreement)}%
                        • ${esc(x.reason)}
                    </small>

                </div>

            `).join("")

            : `
                <div class="sig wait">
                    <b>WAIT — NO CONFIRMED SETUP</b>
                    <p class="muted">
                        Waiting for enough closed candles
                        and aligned checks.
                    </p>
                </div>
            `;


        document.getElementById(
            "pairlist"
        ).innerHTML = (d.results || []).map(x => `

            <div class="pair">

                <span>${esc(x.asset)}</span>

                <span>
                    ${esc(x.direction)}
                    · ${esc(x.confidence || 0)}%
                </span>

            </div>

        `).join("") || "Waiting for first scan.";

    } catch (e) {

        document.getElementById(
            "error"
        ).textContent = String(e);

    }
}


async function startScan() {

    const button = document.getElementById("start");

    button.disabled = true;
    button.textContent = "SCANNING...";

    try {

        const response = await fetch(
            "/api/generate",
            {method: "POST"}
        );

        const result = await response.json();

        if (!result.started) {
            await refresh();
            return;
        }

        const end = Date.now() + 90000;

        while (Date.now() < end) {

            await refresh();

            const d = await getState();

            if (!d.busy && d.last_scan) {
                break;
            }

            await new Promise(
                resolve => setTimeout(resolve, 1000)
            );
        }

    } catch (e) {

        document.getElementById(
            "error"
        ).textContent = String(e);

    } finally {

        button.disabled = false;

        button.textContent =
            "⭐ START / GENERATE SIGNAL";

        refresh();
    }
}


refresh();

setInterval(refresh, 3000);

</script>

</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):

    def log_message(self, *args):
        pass

    def json(self, obj, status=200):

        body = json.dumps(
            obj,
            ensure_ascii=False
        ).encode()

        self.send_response(status)

        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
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

        if path == "/":

            body = PAGE.encode()

            self.send_response(200)

            self.send_header(
                "Content-Type",
                "text/html; charset=utf-8"
            )

            self.send_header(
                "Content-Length",
                str(len(body))
            )

            self.end_headers()

            self.wfile.write(body)

        elif path == "/api/state":

            self.json(app.state())

        elif path == "/health":

            self.json({"ok": True})

        elif path == "/api/candles":

            asset = parse_qs(
                urlparse(self.path).query
            ).get("asset", [""])[0]

            self.json({
                "asset": asset,
                "candles": store.get_candles(
                    asset,
                    60,
                    200
                )
            })

        else:

            self.json(
                {"error": "Not found"},
                404
            )

    def do_POST(self):

        if urlparse(self.path).path == "/api/generate":

            started = app.trigger()

            self.json({
                "ok": True,
                "started": started,
                "busy": app.busy
            })

        else:

            self.json(
                {"error": "Not found"},
                404
            )


if __name__ == "__main__":

    server = ThreadingHTTPServer(
        ("0.0.0.0", PORT),
        Handler
    )

    print(
        "QUOTEX ULTRA AI PRO STARTED:",
        PORT,
        flush=True
    )

    try:

        server.serve_forever()

    except KeyboardInterrupt:
        pass

    finally:

        app.running = False

        try:
            if app.feed:
                app.feed.close()
        except Exception:
            pass

        store.close()

        server.server_close()