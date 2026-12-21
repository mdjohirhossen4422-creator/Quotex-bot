#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
MarketQX experimental feed adapter.
No fake ticks, no fake candles, no fabricated history.
Not an official Quotex API.
"""

import json
import logging
import threading
import time

import websocket

log = logging.getLogger("MarketQX")

WS_URL = (
    "wss://ws2.market-qx.info/socket.io/"
    "?EIO=3&transport=websocket"
)

TARGET_PAIRS = ("AUDCHF_otc", "USDBDT_otc")


class MarketQX:

    def __init__(self):
        self.connected = False
        self.transport_connected = False
        self.feed_blocked = False

        self.last_error = None
        self.last_success = None
        self.last_attempt = None

        self.symbols = []
        self.last_prices = {}
        self.callbacks = []

        self.ws = None
        self.thread = None

        self.stop_event = threading.Event()
        self.lock = threading.RLock()

        self.subscribed = set()

    def add_callback(self, callback):
        with self.lock:
            if callback not in self.callbacks:
                self.callbacks.append(callback)

    def _send_event(self, event, payload=None):
        if not self.ws or not self.transport_connected:
            return False

        try:
            packet = "42" + json.dumps(
                [event, payload or {}],
                separators=(",", ":")
            )
            self.ws.send(packet)
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def _subscribe_targets(self):
        for pair in TARGET_PAIRS:
            if pair in self.subscribed:
                continue

            if self._send_event(
                "instruments/follow",
                {"asset": pair, "period": 60}
            ):
                self.subscribed.add(pair)
                log.info("Subscription requested: %s", pair)

    def _on_open(self, ws):
        self.transport_connected = True
        self.connected = False
        self.feed_blocked = False
        log.info("WebSocket transport opened; waiting for feed handshake")

    def _on_close(self, ws, code, message):
        self.connected = False
        self.transport_connected = False
        self.subscribed.clear()

        log.warning("WebSocket closed: %s %s", code, message)

    def _on_error(self, ws, error):
        message = str(error)

        self.connected = False
        self.transport_connected = False
        self.last_error = message

        if "403" in message or "Forbidden" in message:
            self.feed_blocked = True
            self.last_error = "FEED BLOCKED: Cloudflare HTTP 403"

        log.error("WebSocket error: %s", self.last_error)

    def _extract_ticks(self, obj):
        found = []

        if isinstance(obj, list):
            for item in obj:
                found.extend(self._extract_ticks(item))
            return found

        if not isinstance(obj, dict):
            return found

        pair = (
            obj.get("asset")
            or obj.get("symbol")
            or obj.get("pair")
            or obj.get("instrument")
        )

        price = (
            obj.get("price")
            or obj.get("rate")
            or obj.get("value")
            or obj.get("close")
        )

        if pair and price is not None:
            try:
                pair = str(pair)
                value = float(price)

                stamp = obj.get(
                    "time",
                    obj.get("timestamp", time.time())
                )
                stamp = float(stamp)

                if stamp > 10_000_000_000:
                    stamp /= 1000.0

                if pair in TARGET_PAIRS and value > 0:
                    found.append((pair, value, stamp))

            except (TypeError, ValueError):
                pass

        for value in obj.values():
            if isinstance(value, (dict, list)):
                found.extend(self._extract_ticks(value))

        return found

    def _handle_tick(self, pair, price, stamp):
        self.last_prices[pair] = price
        self.last_success = int(time.time())

        with self.lock:
            callbacks = list(self.callbacks)

        for callback in callbacks:
            try:
                callback(pair, price, stamp)
            except Exception:
                log.exception("Tick callback failed")

    def _on_message(self, ws, message):
        try:
            if message == "2":
                ws.send("3")
                return

            if message.startswith("0"):
                ws.send("40")
                return

            if message == "40":
                self.connected = True
                self.transport_connected = True
                self.last_success = int(time.time())

                self._send_event("instruments/list", {})
                self._subscribe_targets()
                return

            if message.startswith("42"):
                packet = json.loads(message[2:])

                if isinstance(packet, list) and len(packet) >= 2:
                    event = packet[0]
                    payload = packet[1]

                    if (
                        "instrument" in str(event).lower()
                        or "list" in str(event).lower()
                    ):
                        if isinstance(payload, dict):
                            items = payload.get(
                                "instruments",
                                payload.get(
                                    "symbols",
                                    payload.get("data", [])
                                )
                            )

                            if isinstance(items, list):
                                self.symbols = [
                                    x.get("symbol", x.get("asset"))
                                    for x in items
                                    if isinstance(x, dict)
                                ]

                        self._subscribe_targets()

                    for tick in self._extract_ticks(payload):
                        self._handle_tick(*tick)

                return

            try:
                payload = json.loads(message)
            except (ValueError, TypeError):
                return

            for tick in self._extract_ticks(payload):
                self._handle_tick(*tick)

        except Exception as exc:
            self.last_error = "Packet parse error: " + str(exc)
            log.warning("%s", self.last_error)

    def _run(self):
        while not self.stop_event.is_set():

            self.last_attempt = int(time.time())
            self.transport_connected = False
            self.connected = False
            self.subscribed.clear()

            try:
                self.ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close
                )

                self.ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10,
                    origin="https://qxbroker.com"
                )

            except Exception as exc:
                self.last_error = str(exc)
                log.exception("Feed worker failed")

            self.connected = False
            self.transport_connected = False

            if not self.stop_event.is_set():
                self.stop_event.wait(20)

    def connect(self):
        if self.thread and self.thread.is_alive():
            return True

        self.stop_event.clear()

        self.thread = threading.Thread(
            target=self._run,
            daemon=True,
            name="marketqx-websocket"
        )
        self.thread.start()

        return True

    def available_quotex_symbols(self):
        return list(self.symbols)

    def load_history(self, symbol, limit=100):
        return []

    def status(self):
        if self.feed_blocked:
            state = "FEED BLOCKED"
        elif self.last_success is None:
            state = "CONNECTING"
        elif not self.transport_connected:
            state = "DISCONNECTED"
        else:
            state = "CONNECTED"

        return {
            "connected": self.connected,
            "transport_connected": self.transport_connected,
            "feed_blocked": self.feed_blocked,
            "state": state,
            "last_error": self.last_error,
            "last_success": self.last_success,
            "last_attempt": self.last_attempt,
            "symbol_count": len(self.symbols),
            "provider": "MarketQX public WebSocket (experimental)",
            "venue": "Unverified OTC feed",
            "timeframe": "1m",
            "live_stream": self.connected,
            "subscribed": sorted(self.subscribed),
            "prices": dict(self.last_prices),
            "note": (
                "Not an official Quotex API. "
                "No verified feed means no valid signal."
            )
        }

    def close(self):
        self.stop_event.set()

        self.connected = False
        self.transport_connected = False

        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass
