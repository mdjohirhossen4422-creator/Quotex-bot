# ==================================================
# BIQUOTE LIVE TICK ENGINE
# ==================================================

import asyncio
import threading
import time

from datetime import datetime, timezone
from pysignalr.client import SignalRClient

BIQUOTE_HUB = "https://biquote.io/hubs/tick"

# Normal Forex symbols only.
BIQUOTE_SYMBOLS = [
    "EURUSD",
    "AUDCHF",
    "GBPUSD",
    "USDJPY"
]

biquote_lock = threading.RLock()

biquote_state = {
    "connection": "DISCONNECTED",
    "provider": "BiQuote",
    "api_key_required": False,
    "live_ticks": 0,
    "last_update": None,
    "last_error": None,
    "symbols": BIQUOTE_SYMBOLS,
    "ticks": {}
}


def biquote_receive_tick(message):

    if isinstance(message, list):

        items = message

    elif isinstance(message, dict):

        items = [message]

    else:

        return

    with biquote_lock:

        for tick in items:

            if not isinstance(tick, dict):
                continue

            symbol = str(
                tick.get("symbol", "")
            ).upper()

            if symbol not in BIQUOTE_SYMBOLS:
                continue

            try:

                bid = float(tick["bid"])
                ask = float(tick["ask"])
                mid = float(tick["mid"])

                if (
                    bid <= 0
                    or ask <= 0
                    or mid <= 0
                    or ask < bid
                ):
                    continue

                item = {
                    "symbol": symbol,
                    "bid": bid,
                    "ask": ask,
                    "mid": mid,
                    "spread": ask - bid,
                    "timestamp": tick.get("timestamp"),
                    "received_at": time.time(),
                    "source": tick.get("source")
                }

                biquote_state["ticks"][symbol] = item

                biquote_state["live_ticks"] += 1

                biquote_state["last_update"] = time.time()

            except (KeyError, TypeError, ValueError):

                continue


async def biquote_worker():

    client = SignalRClient(BIQUOTE_HUB)

    async def on_open():

        with biquote_lock:

            biquote_state["connection"] = "CONNECTED"
            biquote_state["last_error"] = None

        print("BIQUOTE CONNECTED")

        await client.send(
            "Subscribe",
            [BIQUOTE_SYMBOLS]
        )

        await client.send(
            "SubscribeCandles",
            [BIQUOTE_SYMBOLS, "1m"]
        )

    async def on_close():

        with biquote_lock:

            biquote_state["connection"] = "DISCONNECTED"

        print("BIQUOTE DISCONNECTED")

    async def on_error(error):

        with biquote_lock:

            biquote_state["connection"] = "ERROR"
            biquote_state["last_error"] = str(error)

        print("BIQUOTE ERROR:", error)

    async def on_tick(message):

        biquote_receive_tick(message)

    async def on_candle(message):

        if isinstance(message, list):
            items = message
        elif isinstance(message, dict):
            items = [message]
        else:
            return

        with biquote_lock:

            for candle in items:

                if not isinstance(candle, dict):
                    continue

                symbol = str(
                    candle.get("symbol", "")
                ).upper()

                if symbol not in BIQUOTE_SYMBOLS:
                    continue

                if candle.get("interval") != "1m":
                    continue

                try:

                    values = [
                        float(candle[k])
                        for k in ("open", "high", "low", "close")
                    ]

                    o, h, l, c = values

                    if (
                        min(values) <= 0
                        or h < max(o, c, l)
                        or l > min(o, c, h)
                    ):
                        continue

                    biquote_state.setdefault(
                        "candles", {}
                    )

                    biquote_state["candles"][symbol] = {
                        "symbol": symbol,
                        "interval": "1m",
                        "openTime": candle.get("openTime"),
                        "open": o,
                        "high": h,
                        "low": l,
                        "close": c,
                        "volume": candle.get("volume", 0),
                        "tickVolume": candle.get("tickVolume", 0),
                        "isOpen": False,
                        "source": "BiQuote"
                    }

                except (KeyError, TypeError, ValueError):
                    continue

    client.on_open(on_open)
    client.on_close(on_close)
    client.on_error(on_error)

    client.on("ReceiveTick", on_tick)
    client.on("ReceiveCandle", on_candle)

    await client.run()


def start_biquote():

    def runner():

        while True:

            try:

                asyncio.run(biquote_worker())

            except Exception as exc:

                with biquote_lock:

                    biquote_state["connection"] = "ERROR"
                    biquote_state["last_error"] = str(exc)

                print("BIQUOTE RECONNECT:", exc)

            time.sleep(5)

    thread = threading.Thread(
        target=runner,
        daemon=True,
        name="BiQuote-Live"
    )

    thread.start()


# ==================================================
# BIQUOTE API ROUTES
# ==================================================

@app.route("/api/biquote/state")
def biquote_api_state():

    with biquote_lock:

        return jsonify(biquote_state)


@app.route("/api/biquote/ticks")
def biquote_api_ticks():

    with biquote_lock:

        return jsonify({
            "provider": "BiQuote",
            "connection": biquote_state["connection"],
            "live_ticks": biquote_state["live_ticks"],
            "ticks": dict(biquote_state["ticks"])
        })


@app.route("/api/biquote/candles")
def biquote_api_candles():

    with biquote_lock:

        return jsonify({
            "provider": "BiQuote",
            "candles": dict(
                biquote_state.get("candles", {})
            )
        })


@app.route("/api/biquote/start", methods=["POST"])
def biquote_api_start():

    start_biquote()

    return jsonify({
        "success": True,
        "message": "BiQuote connection requested"
    })
