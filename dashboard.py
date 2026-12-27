import os
import time
import json
import math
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
    logging.exception("Scan import failed: %s", exc)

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

# Free API quota protection:
# 3 requests per round, maximum about 16 rounds/day.
POLL_SECONDS = max(
    5400,
    int(os.getenv("OTCFEED_POLL_SECONDS", "5400"))
)

MAX_AGE = 180
MAX_CANDLES = 100

store = CandleStore()
lock = threading.RLock()

feed_state = {
    "connection": "STARTING",
    "last_update": None,
    "last_error": None,
    "source": "OTCFeed public keyless candles",
    "live_ticks": 0,
    "live_stream_available": False,
    "pairs": {}
}

for symbol in ALL_PAIRS:
    feed_state["pairs"][symbol] = {
        "status": "WAIT",
        "candles": 0,
        "last_candle": None,
        "last_price": None,
        "age_seconds": None,
        "reason": "Waiting for feed"
    }


def timestamp_of(candle):
    value = candle.get(
        "timestamp",
        candle.get("time", 0)
    )
    value = int(float(value))

    if value > 10_000_000_000:
        value //= 1000

    return value


def parse_bool(value):
    if isinstance(value, str):
        return value.strip().lower() in (
            "1", "true", "yes", "complete"
        )
    return bool(value)


def fetch_public_candles(symbol):
    if symbol not in SUPPORTED_PAIRS:
        raise RuntimeError(
            "No verified keyless feed for " + symbol
        )

    params = urllib.parse.urlencode({
        "symbol": symbol,
        "tf": "1m",
        "limit": MAX_CANDLES
    })

    req = urllib.request.Request(
        FEED_URL + "?" + params,
        headers={
            "User-Agent": "QX-QUANT/2.0",
            "Accept": "application/json"
        }
    )

    with urllib.request.urlopen(req, timeout=25) as response:
        data = json.loads(
            response.read().decode("utf-8")
        )

    if not isinstance(data, dict) or not data.get("ok"):
        raise RuntimeError("Invalid feed response")

    if data.get("symbol") != symbol:
        raise RuntimeError("Feed symbol mismatch")

    result = []
    unique = {}

    for candle in data.get("candles", []):
        try:
            timestamp = timestamp_of(candle)

            o = float(candle["open"])
            h = float(candle["high"])
            low = float(candle["low"])
            c = float(candle["close"])

            complete = parse_bool(
                candle.get("complete", False)
            )

            values = [o, h, low, c]

            if timestamp <= 0:
                continue

            if not all(math.isfinite(x) for x in values):
                continue

            if min(values) <= 0:
                continue

            if h < max(o, low, c):
                continue

            if low > min(o, h, c):
                continue

            item = {
                "timestamp": timestamp,
                "open": o,
                "high": h,
                "low": low,
                "close": c,
                "volume": float(candle.get("volume", 0) or 0),
                "complete": complete
            }

            if complete:
                unique[timestamp] = item

        except (
            KeyError, TypeError, ValueError,
            OverflowError
        ):
            continue

    result = [
        unique[t] for t in sorted(unique)
    ]

    if not result:
        raise RuntimeError("No valid completed candles")

    return result


def update_pair(symbol):
    try:
        candles = fetch_public_candles(symbol)

        saved = store.add_many(symbol, candles)

        all_candles = store.get_candles(
            symbol,
            limit=MAX_CANDLES,
            completed_only=True
        )

        latest = all_candles[-1] if all_candles else None

        if latest:
            age = int(
                time.time() - latest["timestamp"]
            )
        else:
            age = None

        fresh = (
            age is not None
            and 0 <= age <= MAX_AGE
        )

        with lock:
            feed_state["pairs"][symbol] = {
                "status": "CONNECTED" if fresh else "WAIT",
                "candles": len(all_candles),
                "last_candle": (
                    latest["timestamp"] if latest else None
                ),
                "last_price": (
                    latest["close"] if latest else None
                ),
                "age_seconds": age,
                "reason": (
                    "Fresh completed candle"
                    if fresh else
                    "Candle data is stale; waiting for update"
                )
            }

        logging.info(
            "%s received=%s saved=%s total=%s age=%s",
            symbol, len(candles), saved,
            len(all_candles), age
        )

        return fresh

    except Exception as exc:
        logging.exception("Feed error: %s", symbol)

        with lock:
            old = feed_state["pairs"][symbol]

            old["status"] = "WAIT"
            old["reason"] = str(exc)

            feed_state["last_error"] = (
                symbol + ": " + str(exc)
            )

        return False


def scan_once():
    successes = 0

    for symbol in SUPPORTED_PAIRS:
        successes += int(update_pair(symbol))
        time.sleep(3)

    with lock:
        feed_state["last_update"] = int(time.time())

        feed_state["connection"] = (
            "CONNECTED" if successes else "WAIT"
        )

    logging.info(
        "Feed round complete: fresh=%s/%s",
        successes, len(SUPPORTED_PAIRS)
    )


def feed_worker():
    logging.info(
        "OTCFeed worker started; interval=%s",
        POLL_SECONDS
    )

    while True:
        try:
            scan_once()
        except Exception:
            logging.exception("Feed worker failed")

        time.sleep(POLL_SECONDS)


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
    age = int(time.time() - latest["timestamp"])

    if age < 0 or age > MAX_AGE:
        return {
            "signal": "WAIT",
            "reason": "Latest candle is stale or timestamp is invalid",
            "age_seconds": age,
            "candles": len(candles)
        }

    if analyze_pair is None:
        return {
            "signal": "WAIT",
            "reason": "Signal engine unavailable"
        }

    try:
        result = analyze_pair(candles)

        if not isinstance(result, dict):
            return {
                "signal": "WAIT",
                "reason": "Invalid analysis result"
            }

        signal = str(
            result.get("signal", "WAIT")
        ).upper()

        if signal not in ("UP", "DOWN"):
            result["signal"] = "WAIT"
            result["data_age_seconds"] = age
            return result

        result["signal"] = signal
        result["source"] = "OTCFeed public candles"
        result["data_age_seconds"] = age

        return result

    except Exception as exc:
        logging.exception("Analysis failed")

        return {
            "signal": "WAIT",
            "reason": "Analysis error: " + str(exc)
        }


@app.route("/")
def home():
    if (BASE_DIR / "index.html").exists():
        return send_from_directory(
            str(BASE_DIR), "index.html"
        )

    return jsonify({
        "app": "QX QUANT",
        "status": "RUNNING",
        "message": "index.html not found"
    })


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "status": "RUNNING"
    })


@app.route("/api/state")
def api_state():
    with lock:
        current = json.loads(
            json.dumps(feed_state)
        )

    current["total_candles"] = store.count()
    current["signals"] = {
        symbol: get_signal(symbol)
        for symbol in ALL_PAIRS
    }

    return jsonify(current)


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get(
        "symbol", "EURUSD_otc"
    )

    if symbol not in ALL_PAIRS:
        return jsonify({
            "ok": False,
            "error": "Unknown pair"
        }), 400

    try:
        limit = int(request.args.get("limit", 100))
        limit = max(1, min(limit, 500))
    except ValueError:
        limit = 100

    candles = store.get_candles(
        symbol,
        limit=limit,
        completed_only=True
    )

    latest = candles[-1] if candles else None
    age = (
        int(time.time() - latest["timestamp"])
        if latest else None
    )

    return jsonify({
        "ok": True,
        "symbol": symbol,
        "candles": candles,
        "count": len(candles),
        "age_seconds": age,
        "fresh": (
            age is not None and 0 <= age <= MAX_AGE
        )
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
        "keyless_supported": SUPPORTED_PAIRS,
        "live_ticks": False
    })


if __name__ == "__main__":
    worker = threading.Thread(
        target=feed_worker,
        daemon=True,
        name="otcfeed-worker"
    )
    worker.start()

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False,
        threaded=True
    )
