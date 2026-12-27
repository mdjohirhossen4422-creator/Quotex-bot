import os
import time
import json
import logging
import threading
import urllib.request
import urllib.parse
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

from candle_store import CandleStore

try:
    from scan import analyze_pair
except Exception as exc:
    analyze_pair = None
    logging.error("SCAN IMPORT ERROR: %s", exc)


# ---------------- CONFIG ----------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
PORT = int(os.getenv("PORT", "10000"))

FEED_URL = "https://otcfeed.com/v1/candles"

SUPPORTED_PAIRS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc"
]

ALL_PAIRS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc"
]

# Free daily quota is limited.
# 3 requests every 90 minutes = 24 requests/day.
POLL_SECONDS = max(
    5400,
    int(os.getenv("OTCFEED_POLL_SECONDS", "5400"))
)

MAX_CANDLES = 100
MAX_DATA_AGE = 180

store = CandleStore()

state_lock = threading.RLock()

feed_state = {
    "connection": "STARTING",
    "last_update": None,
    "last_error": None,
    "source": "OTCFeed public keyless candles",
    "pairs": {}
}

for pair in ALL_PAIRS:
    feed_state["pairs"][pair] = {
        "status": "WAIT",
        "candles": 0,
        "last_candle": None,
        "reason": "Waiting for data"
    }


# ---------------- PUBLIC FEED ----------------

def fetch_public_candles(symbol):
    if symbol not in SUPPORTED_PAIRS:
        return {
            "ok": False,
            "reason": "No keyless public feed for this pair"
        }

    params = urllib.parse.urlencode({
        "symbol": symbol,
        "tf": "1m",
        "limit": MAX_CANDLES
    })

    url = FEED_URL + "?" + params

    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "QX-QUANT/1.0",
            "Accept": "application/json"
        }
    )

    with urllib.request.urlopen(req, timeout=20) as response:
        raw = response.read().decode("utf-8")

    data = json.loads(raw)

    if not data.get("ok"):
        return {
            "ok": False,
            "reason": "Feed returned no data"
        }

    result = []

    for candle in data.get("candles", []):
        try:
            item = {
                "time": int(candle["time"]),
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"]),
                "complete": bool(
                    candle.get("complete", False)
                )
            }

            if item["complete"]:
                result.append(item)

        except (KeyError, TypeError, ValueError):
            continue

    return {
        "ok": True,
        "candles": result
    }


# ---------------- DATA UPDATE ----------------

def update_pair(symbol):
    try:
        result = fetch_public_candles(symbol)

        if not result.get("ok"):
            reason = result.get("reason", "No data")

            with state_lock:
                feed_state["pairs"][symbol].update({
                    "status": "WAIT",
                    "reason": reason
                })

            return False

        candles = result.get("candles", [])

        saved = store.add_many(symbol, candles)

        all_candles = store.get_candles(
            symbol,
            limit=MAX_CANDLES,
            completed_only=True
        )

        latest = all_candles[-1] if all_candles else None

        with state_lock:
            feed_state["pairs"][symbol].update({
                "status": "CONNECTED" if latest else "WAIT",
                "candles": len(all_candles),
                "last_candle": (
                    latest["timestamp"] if latest else None
                ),
                "reason": (
                    "Candles received; checking freshness"
                    if latest else "No completed candles"
                )
            })

        logging.info(
            "%s: received=%s saved=%s total=%s",
            symbol, len(candles), saved, len(all_candles)
        )

        return True

    except Exception as exc:
        logging.exception("FEED ERROR %s", symbol)

        with state_lock:
            feed_state["pairs"][symbol].update({
                "status": "WAIT",
                "reason": str(exc)
            })
            feed_state["last_error"] = str(exc)

        return False


def scan_once():
    success = 0

    for symbol in SUPPORTED_PAIRS:
        if update_pair(symbol):
            success += 1

        # Avoid sending requests too quickly.
        time.sleep(3)

    with state_lock:
        feed_state["last_update"] = int(time.time())
        feed_state["connection"] = (
            "CONNECTED" if success else "WAIT"
        )

    logging.info(
        "Feed scan finished: %s/%s pairs",
        success, len(SUPPORTED_PAIRS)
    )


def feed_worker():
    logging.info("Keyless OTC feed worker started")

    while True:
        scan_once()
        time.sleep(POLL_SECONDS)


# ---------------- SIGNAL ENGINE ----------------

def get_signal(symbol):
    if symbol not in ALL_PAIRS:
        return {
            "signal": "WAIT",
            "reason": "Unknown pair"
        }

    if symbol not in SUPPORTED_PAIRS:
        return {
            "signal": "WAIT",
            "reason": "No verified keyless data for this pair"
        }

    candles = store.get_candles(
        symbol,
        limit=MAX_CANDLES,
        completed_only=True
    )

    if len(candles) < 13:
        return {
            "signal": "WAIT",
            "reason": "Need at least 13 completed candles",
            "candles": len(candles)
        }

    latest = candles[-1]
    age = time.time() - float(latest["timestamp"])

    if age < -60 or age > MAX_DATA_AGE:
        return {
            "signal": "WAIT",
            "reason": "Latest candle is stale or timestamp is invalid",
            "age_seconds": int(age)
        }

    if analyze_pair is None:
        return {
            "signal": "WAIT",
            "reason": "Signal engine could not load"
        }

    try:
        result = analyze_pair(candles)

        if not isinstance(result, dict):
            return {
                "signal": "WAIT",
                "reason": "Invalid analysis result"
            }

        signal = str(result.get("signal", "WAIT")).upper()

        if signal not in ("UP", "DOWN"):
            return {
                "signal": "WAIT",
                "reason": result.get(
                    "reason", "Confirmation not sufficient"
                )
            }

        result["signal"] = signal
        result["source"] = "OTCFeed"
        result["data_age_seconds"] = int(age)

        return result

    except Exception as exc:
        logging.exception("SIGNAL ERROR %s", symbol)

        return {
            "signal": "WAIT",
            "reason": "Analysis error: " + str(exc)
        }


# ---------------- API ROUTES ----------------

@app.route("/")
def home():
    index_file = BASE_DIR / "index.html"

    if index_file.exists():
        return send_from_directory(str(BASE_DIR), "index.html")

    return jsonify({
        "app": "QX QUANT",
        "status": "RUNNING",
        "message": "Backend is active",
        "endpoints": [
            "/api/state",
            "/api/candles?symbol=EURUSD_otc",
            "/api/signal?symbol=EURUSD_otc"
        ]
    })


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "status": "running"
    })


@app.route("/api/state")
def api_state():
    with state_lock:
        current = json.loads(json.dumps(feed_state))

    current["total_candles"] = store.count()
    current["signals"] = {
        pair: get_signal(pair)
        for pair in ALL_PAIRS
    }

    return jsonify(current)


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get(
        "symbol", "EURUSD_otc"
    )

    limit = request.args.get("limit", "100")

    if symbol not in ALL_PAIRS:
        return jsonify({
            "ok": False,
            "error": "Unknown pair"
        }), 400

    try:
        limit = max(1, min(int(limit), 500))
    except ValueError:
        limit = 100

    candles = store.get_candles(
        symbol,
        limit=limit,
        completed_only=True
    )

    return jsonify({
        "ok": True,
        "symbol": symbol,
        "candles": candles,
        "count": len(candles)
    })


@app.route("/api/signal")
def api_signal():
    symbol = request.args.get(
        "symbol", "EURUSD_otc"
    )

    return jsonify({
        "ok": True,
        "symbol": symbol,
        **get_signal(symbol)
    })


@app.route("/api/pairs")
def api_pairs():
    return jsonify({
        "pairs": ALL_PAIRS,
        "keyless_supported": SUPPORTED_PAIRS
    })


# ---------------- START SERVER ----------------

if __name__ == "__main__":
    worker = threading.Thread(
        target=feed_worker,
        daemon=True
    )
    worker.start()

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )
