#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
MarketQX WebSocket tick client.

Receives market ticks and forwards them to CandleStore.
No fabricated prices or candles.
"""

import json
import time
import logging
import threading
import os

try:
    import websocket
except ImportError:
    websocket = None


log = logging.getLogger("MarketQX")

WS_URL = "wss://ws2.market-qx.info/socket.io/?EIO=3&transport=websocket"

TARGET_PAIRS = (
    "USDBDT_otc",
    "AUDCHF_otc",
)

RECONNECT_DELAY = 15
PING_INTERVAL = 25
PING_TIMEOUT = 10


class MarketQX:

    def __init__(self):
        self.ws = None
        self.connected = False
        self.running = False

        self.callbacks = []
        self.lock = threading.RLock()

        self.last_error = None
        self.last_message = None
        self.last_tick_time = 0
        self.tick_count = 0

        self.thread = None
        self.ws_thread = None

    def add_callback(self, callback):
        if callable(callback):
            self.callbacks.append(callback)

    def _emit_tick(self, pair, price, timestamp=None):
        try:
            price = float(price)
            timestamp = float(
                timestamp if timestamp is not None else time.time()
            )

            if price <= 0:
                return

            with self.lock:
                self.tick_count += 1
                self.last_tick_time = int(time.time())

            for callback in list(self.callbacks):
                try:
                    callback(pair, price, timestamp)
                except Exception:
                    log.exception("Tick callback failed")

        except (TypeError, ValueError):
            return

    def _extract_tick(self, data):
        """
        Accept common JSON tick structures.
        Unknown message formats are ignored.
        """

        if isinstance(data, str):
            try:
                data = json.loads(data)
            except Exception:
                return

        if isinstance(data, list):
            for item in data:
                self._extract_tick(item)
            return

        if not isinstance(data, dict):
            return

        pair = (
            data.get("pair")
            or data.get("symbol")
            or data.get("asset")
            or data.get("instrument")
        )

        price = (
            data.get("price")
            or data.get("rate")
            or data.get("close")
            or data.get("value")
        )

        timestamp = (
            data.get("timestamp")
            or data.get("time")
            or data.get("ts")
        )

        if isinstance(pair, str) and price is not None:
            pair = pair.strip()

            if pair in TARGET_PAIRS:
                self._emit_tick(pair, price, timestamp)

        # Some providers wrap the actual event.
        for key in ("data", "payload", "tick", "message"):
            nested = data.get(key)

            if isinstance(nested, (dict, list)):
                self._extract_tick(nested)

    def _on_open(self, ws):
        self.connected = True
        self.last_error = None

        log.info("MarketQX WebSocket connected")

        # Socket.IO / Engine.IO heartbeat response is handled
        # by the message handler.

    def _on_message(self, ws, message):
        self.last_message = int(time.time())

        try:
            if not message:
                return

            # Engine.IO open packet.
            if message.startswith("0"):
                log.info("Engine.IO handshake received")
                return

            # Engine.IO ping -> pong.
            if message.startswith("2"):
                try:
                    ws.send("3" + message[1:])
                except Exception:
                    log.exception("Heartbeat response failed")
                return

            # Socket.IO event packet.
            if message.startswith("42"):
                payload = message[2:]

                try:
                    event = json.loads(payload)
                except Exception:
                    return

                if isinstance(event, list) and len(event) >= 2:
                    event_name = event[0]
                    event_data = event[1]

                    log.debug(
                        "MarketQX event received: %s",
                        event_name
                    )

                    self._extract_tick(event_data)

                return

            # Direct JSON packet.
            if message.startswith("{") or message.startswith("["):
                self._extract_tick(message)

        except Exception:
            log.exception("Message processing failed")

    def _on_error(self, ws, error):
        self.last_error = str(error)
        self.connected = False

        log.error("MarketQX WebSocket error: %s", error)

    def _on_close(self, ws, code, reason):
        self.connected = False

        log.warning(
            "MarketQX WebSocket closed: code=%s reason=%s",
            code,
            reason
        )

    def _run_connection(self):
        if websocket is None:
            self.last_error = (
                "websocket-client package is missing"
            )
            log.error(self.last_error)
            return

        while self.running:
            try:
                log.info("Connecting to MarketQX feed")

                self.ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )

                self.ws.run_forever(
                    ping_interval=PING_INTERVAL,
                    ping_timeout=PING_TIMEOUT
                )

            except Exception as exc:
                self.last_error = str(exc)
                self.connected = False
                log.exception("MarketQX connection failed")

            if self.running:
                log.warning(
                    "MarketQX reconnecting in %s seconds",
                    RECONNECT_DELAY
                )
                time.sleep(RECONNECT_DELAY)

    def connect(self):
        if self.running:
            return

        self.running = True

        self.thread = threading.Thread(
            target=self._run_connection,
            name="MarketQX-WebSocket",
            daemon=True
        )

        self.thread.start()

    def close(self):
        self.running = False
        self.connected = False

        try:
            if self.ws:
                self.ws.close()
        except Exception:
            log.exception("WebSocket close failed")

    def status(self):
        return {
            "provider": "MarketQX",
            "connected": self.connected,
            "running": self.running,
            "ticks": self.tick_count,
            "last_tick": self.last_tick_time,
            "last_message": self.last_message,
            "last_error": self.last_error,
            "url": WS_URL
        }
