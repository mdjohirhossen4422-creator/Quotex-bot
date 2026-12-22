#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - MARKET QX FEED CONNECTOR
Python 3.12
Socket.IO / Engine.IO WebSocket
M1 Candle Feed
"""

import os
import json
import time
import threading
import logging

try:
    import websocket
except ImportError:
    websocket = None


# ---------------- CONFIG ----------------

FEED_URL = "wss://ws2.market-qx.info/socket.io/"
PERIODS = [60]

RECONNECT_DELAY = 15
MAX_RECONNECT_DELAY = 120

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("MARKET_QX")


# ---------------- HELPERS ----------------

def timestamp(value=None):
    if value is None:
        return int(time.time())

    try:
        return int(float(value))
    except (ValueError, TypeError):
        return int(time.time())


def classify_source(symbol):
    symbol = str(symbol).upper()

    if "OTC" in symbol:
        return "otc"

    return "live"


# ---------------- FEED CLASS ----------------

class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True,
        store=None,
        url=None,
        **kwargs
    ):

        self.assets = list(assets or [])
        self.periods = list(periods or PERIODS)

        self.wait_instruments = wait_instruments
        self.verbose = verbose

        self.store = store
        self.url = url or FEED_URL

        self.connected = False
        self.running = False

        self.error = None
        self.last_message = None
        self.last_tick = 0

        self.tick_count = 0
        self.candle_count = 0

        self.ws = None
        self.thread = None

        self.lock = threading.RLock()
        self.stop_event = threading.Event()

    # ---------------- LOG ----------------

    def _log(self, message):

        if self.verbose:
            log.info(message)

    # ---------------- CONNECT ----------------

    def _on_open(self, ws):

        self._log("WebSocket connected")

        self.connected = True
        self.error = None

        # Engine.IO v3 Socket.IO namespace connection
        ws.send("40")

    # ---------------- MESSAGE ----------------

    def _on_message(self, ws, message):

        self.last_message = time.time()

        if message == "2":
            ws.send("3")
            return

        if message.startswith("0"):

            self._log("Engine.IO handshake received")

            try:
                data = json.loads(message[1:])
                self._log(
                    "Engine.IO session: "
                    + str(data.get("sid", "unknown"))
                )
            except Exception:
                pass

            return

        if message == "40":

            self.connected = True
            self._log("Socket.IO namespace connected")
            return

        if message.startswith("42"):

            try:
                payload = json.loads(message[2:])

                if isinstance(payload, list):
                    self._handle_event(payload)

            except Exception as exc:
                self._log("Event parsing error: " + str(exc))

            return

        if message.startswith("41"):
            self.connected = False
            self.error = "Socket.IO disconnected"
            return

        if message.startswith("44"):
            self.connected = False
            self.error = "Socket.IO connection rejected"
            return

    # ---------------- EVENT ----------------

    def _handle_event(self, payload):

        if len(payload) < 2:
            return

        event_name = str(payload[0])
        event_data = payload[1]

        self._log(
            "Socket.IO event received: " + event_name
        )

        # MarketQX instrument subscription and tick
        # event formats must be confirmed from the
        # provider's authorized protocol documentation.

        if not isinstance(event_data, dict):
            return

        self._log(
            "Event data received; awaiting verified "
            "instrument/tick format."
        )

    # ---------------- ERROR ----------------

    def _on_error(self, ws, error):

        self.connected = False
        self.error = str(error)

        log.error("MARKET QX FEED ERROR: %s", error)

    # ---------------- CLOSE ----------------

    def _on_close(self, ws, code, message):

        self.connected = False

        self._log(
            "WebSocket closed: "
            + str(code)
            + " "
            + str(message)
        )

    # ---------------- WORKER ----------------

    def _worker(self):

        delay = RECONNECT_DELAY

        while not self.stop_event.is_set():

            if websocket is None:

                self.error = (
                    "websocket-client missing. "
                    "Install websocket-client."
                )

                log.error(self.error)
                break

            try:

                self._log("Connecting to MarketQX...")

                self.ws = websocket.WebSocketApp(
                    self.url + "?EIO=3&transport=websocket",
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close
                )

                self.ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10
                )

                if self.connected:
                    delay = RECONNECT_DELAY

            except Exception as exc:

                self.connected = False
                self.error = str(exc)

                log.exception("FEED LOOP ERROR")

            if self.stop_event.is_set():
                break

            self._log(
                "Reconnect after "
                + str(delay)
                + " seconds"
            )

            self.stop_event.wait(delay)

            delay = min(
                delay * 2,
                MAX_RECONNECT_DELAY
            )

        self.running = False

    # ---------------- START ----------------

    def start(self, store=None):

        if self.running:
            return True

        if store is not None:
            self.store = store

        self.stop_event.clear()
        self.running = True

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="MarketQX-Feed"
        )

        self.thread.start()

        return True

    # ---------------- STOP ----------------

    def stop(self):

        self.stop_event.set()

        if self.ws:

            try:
                self.ws.close()
            except Exception:
                pass

        self.connected = False
        self.running = False

        return True

    # ---------------- STATUS ----------------

    def get_status(self):

        return {
            "provider": "MarketQX",
            "connected": self.connected,
            "running": self.running,
            "error": self.error,
            "tick_count": self.tick_count,
            "candle_count": self.candle_count,
            "last_tick": self.last_tick,
            "last_message": self.last_message,
            "assets": self.assets,
            "periods": self.periods
        }


# ---------------- MAIN ----------------

if __name__ == "__main__":

    feed = MultiFeed(
        periods=[60],
        wait_instruments=75,
        verbose=True
    )

    print("QX QUANT MARKET QX FEED")
    print("Starting connection...")

    feed.start()

    try:

        while True:

            print(feed.get_status())
            time.sleep(10)

    except KeyboardInterrupt:

        feed.stop()
        print("Feed stopped.")