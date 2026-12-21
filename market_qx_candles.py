#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Keyless MarketQX public WebSocket adapter.
This is an experimental public-feed connection, not an official Quotex API.
"""

import json
import logging
import os
import threading
import time

import websocket

log = logging.getLogger("MarketQX")

WS_URL = "wss://ws2.market-qx.info/socket.io/?EIO=3&transport=websocket"

TARGET_PAIRS = ("AUDCHF_otc", "USDBDT_otc")


class MarketQX:

    def __init__(self):
        self.connected = False
        self.last_error = None
        self.last_success = None
        self.symbols = []
        self.last_prices = {}
        self.callbacks = []
        self.ws = None
        self.thread = None
        self.stop_event = threading.Event()
        self.lock = threading.RLock()
        self.subscribed = set()

    def add_callback(self, callback):
        if callback not in self.callbacks:
            self.callbacks.append(callback)

    def _send_event(self, event, payload=None):
        if not self.ws or not self.connected:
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

            sent = self._send_event(
                "instruments/follow",
                {"asset": pair, "period": 60}
            )

            if sent:
                self.subscribed.add(pair)
                log.info("Subscription requested: %s", pair)

    def _on_open(self, ws):
        log.info("WebSocket transport opened")
        self.last_error = None

    def _on_close(self, ws, code, message):
        self.connected = False
        self.subscribed.clear()
        log.warning("WebSocket closed: %s %s", code, message)

    def _on_error(self, ws, error):
        self.last_error = str(error)
        self.connected = False
        log.error("WebSocket error: %s", error)

    def _extract_ticks(self, obj):
        """Extract tick records from common nested JSON packet shapes."""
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
                stamp = obj.get("time", obj.get("timestamp", time.time()))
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

    def _on_message(self, ws, message):
        try:
            if message == "2":
                ws.send("3")
                return

            if message.startswith("0"):
                # Engine.IO handshake completed.
                ws.send("40")
                return

            if message == "40":
                self.connected = True
                self.last_success = int(time.time())
                self._send_event("instruments/list", {})
                self._subscribe_targets()
                return

            if message.startswith("42"):
                packet = json.loads(message[2:])
                if isinstance(packet, list) and len(packet) >= 2:
                    event = packet[0]
                    payload = packet[1]

                    if "instrument" in str(event).lower() or "list" in str(event).lower():
                        if isinstance(payload, dict):
                            items = payload.get(
                                "instruments",
                                payload.get("symbols", payload.get("data", []))
                            )
                            if isinstance(items, list):
                                self.symbols = [
                                    x.get("symbol", x.get("asset"))
                                    for x in items
                                    if isinstance(x, dict)
                                ]
                        self._subscribe_targets()

                    ticks = self._extract_ticks(payload)
                    for pair, price, stamp in ticks:
                        self.last_prices[pair] = price
                        self.last_success = int(time.time())
                        for callback in list(self.callbacks):
                            try:
                                callback(pair, price, stamp)
                            except Exception:
                                log.exception("Tick callback failed")
                return

            # Some servers send raw JSON instead of Socket.IO events.
            try:
                payload = json.loads(message)
            except ValueError:
                return

            for pair, price, stamp in self._extract_ticks(payload):
                self.last_prices[pair] = price
                self.last_success = int(time.time())
                for callback in list(self.callbacks):
                    callback(pair, price, stamp)

        except Exception as exc:
            self.last_error = "Packet parse error: " + str(exc)
            log.debug("Ignored packet: %s", exc)

    def _run(self):
        while not self.stop_event.is_set():
            try:
                self.connected = False
                self.subscribed.clear()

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
                log.exception("WebSocket worker failed")

            self.connected = False
            if not self.stop_event.is_set():
                self.stop_event.wait(10)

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
        # Public stream adapter does not provide verified history.
        return []

    def status(self):
        return {
            "connected": self.connected,
            "transport_connected": self.connected,
            "last_error": self.last_error,
            "last_success": self.last_success,
            "symbol_count": len(self.symbols),
            "provider": "MarketQX public WebSocket (experimental)",
            "venue": "unverified OTC feed",
            "timeframe": "1m",
            "live_stream": self.connected,
            "subscribed": sorted(self.subscribed),
            "note": "Not an official Quotex API; feed compatibility is not guaranteed"
        }

    def close(self):
        self.stop_event.set()
        self.connected = False
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass