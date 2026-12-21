#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Keyless MarketQX public WebSocket adapter.
Real ticks only. No fake candles or fabricated history.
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

TARGET_PAIRS = (
    "AUDCHF_otc",
    "USDBDT_otc",
)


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
        self.last_message = None

    def add_callback(self, callback):
        with self.lock:
            if callback not in self.callbacks:
                self.callbacks.append(callback)

    def _send(self, packet):
        if not self.ws or not self.transport_connected:
            return False

        try:
            self.ws.send(packet)
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def _send_event(self, event, payload=None):
        packet = ["{}".format(event)]

        if payload is not None:
            packet.append(payload)

        return self._send(
            "42" + json.dumps(packet, separators=(",", ":"))
        )

    def _subscribe(self):
        for pair in TARGET_PAIRS:
            if pair in self.subscribed:
                continue

            # Public feed protocol: follow the symbol string.
            if self._send_event(
                "instruments/follow", pair
            ):
                self.subscribed.add(pair)
                log.info("Subscription requested: %s", pair)

    def _on_open(self, ws):
        self.transport_connected = True
        self.connected = False
        self.feed_blocked = False

        log.info("WebSocket transport opened")

    def _on_close(self, ws, code, message):
        self.connected = False
        self.transport_connected = False
        self.subscribed.clear()

        log.warning(
            "WebSocket closed: %s %s", code, message
        )

    def _on_error(self, ws, error):
        message = str(error)

        self.connected = False
        self.transport_connected = False
        self.last_error = message

        if "403" in message or "Forbidden" in message:
            self.feed_blocked = True
            self.last_error = (
                "FEED BLOCKED: Cloudflare HTTP 403"
            )

        log.error("WebSocket error: %s", self.last_error)

    def _normal_timestamp(self, value):
        stamp = float(value)

        if stamp > 10_000_000_000:
            stamp /= 1000.0

        return stamp

    def _extract_ticks(self, obj):
        found = []

        if isinstance(obj, list):

            # Public MarketQX tick format:
            # [symbol, timestamp, price, direction]
            if (
                len(obj) >= 3
                and isinstance(obj[0], str)
                and obj[0] in TARGET_PAIRS
            ):
                try:
                    pair = obj[0]
                    stamp = self._normal_timestamp(obj[1])
                    price = float(obj[2])

                    if price > 0 and stamp > 0:
                        found.append((pair, price, stamp))

                except (TypeError, ValueError):
                    pass

            else:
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

                stamp = self._normal_timestamp(
                    obj.get(
                        "time",
                        obj.get(
                            "timestamp",
                            obj.get("ts", time.time())
                        )
                    )
                )

                if pair in TARGET_PAIRS and value > 0:
                    found.append((pair, value, stamp))

            except (TypeError, ValueError):
                pass

        for value in obj.values():
            if isinstance(value, (dict, list)):
                found.extend(self._extract_ticks(value))

        return found

    def _handle_tick(self, pair, price, stamp):
        with self.lock:
            self.last_prices[pair] = price
            self.last_success = int(time.time())
            callbacks = list(self.callbacks)

        for callback in callbacks:
            try:
                callback(pair, price, stamp)
            except Exception:
                log.exception("Tick callback failed")

        log.debug(
            "REAL TICK %s price=%s time=%s",
            pair, price, stamp
        )

    def _parse_payload(self, payload):
        if isinstance(payload, bytes):
            # Binary Socket.IO payload may start with 0x04.
            if payload[:1] == b"\x04":
                payload = payload[1:]

            try:
                payload = payload.decode(
                    "utf-8", errors="ignore"
                )
            except Exception:
                return

        if not isinstance(payload, str):
            return

        payload = payload.strip()

        if not payload:
            return

        # Engine.IO heartbeat.
        if payload == "2":
            self._send("3")
            return

        # Engine.IO open handshake.
        if payload.startswith("0"):
            self._send("40")
            return

        # Socket.IO connection acknowledgement.
        if payload == "40":
            self.connected = True
            self.transport_connected = True

            log.info("Socket.IO connected")

            self._send_event("instruments/list")
            self._subscribe()
            return

        # Engine.IO close.
        if payload == "1":
            self.connected = False
            self.transport_connected = False
            return

        # Socket.IO / binary event packets.
        if payload.startswith("42") or payload.startswith("45"):
            start = payload.find("[")

            if start < 0:
                return

            try:
                packet = json.loads(payload[start:])
            except (ValueError, TypeError):
                return

            if isinstance(packet, list) and packet:
                event = str(packet[0])
                data = packet[1] if len(packet) > 1 else None

                if (
                    "instrument" in event.lower()
                    or "list" in event.lower()
                ):
                    self._read_symbols(data)
                    self._subscribe()

                if data is not None:
                    for tick in self._extract_ticks(data):
                        self._handle_tick(*tick)

            return

        # Binary frame or direct JSON data.
        try:
            data = json.loads(payload)
        except (ValueError, TypeError):
            return

        self._read_symbols(data)

        for tick in self._extract_ticks(data):
            self._handle_tick(*tick)

    def _read_symbols(self, data):
        if isinstance(data, dict):
            data = data.get(
                "instruments",
                data.get("symbols", data.get("data", []))
            )

        if not isinstance(data, list):
            return

        found = []

        for item in data:
            if isinstance(item, dict):
                symbol = (
                    item.get("symbol")
                    or item.get("asset")
                )

                if symbol:
                    found.append(str(symbol))

            elif isinstance(item, list) and len(item) > 1:
                if isinstance(item[1], str):
                    found.append(item[1])

        if found:
            self.symbols = list(dict.fromkeys(found))

            log.info(
                "Instrument list received: %s",
                len(self.symbols)
            )

    def _on_message(self, ws, message):
        self.last_message = int(time.time())

        try:
            self._parse_payload(message)
        except Exception as exc:
            self.last_error = "Packet error: " + str(exc)
            log.exception("Message processing failed")

    def _run(self):
        while not self.stop_event.is_set():

            self.last_attempt = int(time.time())
            self.connected = False
            self.transport_connected = False
            self.subscribed.clear()

            try:
                headers = [
                    "Accept-Language: en-US,en;q=0.9",
                    "Cache-Control: no-cache",
                    "Pragma: no-cache",
                    "User-Agent: Mozilla/5.0 "
                    "(Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 "
                    "(KHTML, like Gecko) "
                    "Chrome/131.0 Safari/537.36"
                ]

                self.ws = websocket.WebSocketApp(
                    WS_URL,
                    header=headers,
                    origin="https://market-qx.info",
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close
                )

                self.ws.run_forever(
                    ping_interval=0,
                    skip_utf8_validation=True
                )

            except Exception as exc:
                self.last_error = str(exc)
                log.exception("Feed worker failed")

            self.connected = False
            self.transport_connected = False
            self.subscribed.clear()

            if not self.stop_event.is_set():
                delay = 60 if self.feed_blocked else 20
                self.stop_event.wait(delay)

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
        # No verified public history endpoint.
        return []

    def status(self):
        if self.feed_blocked:
            state = "FEED BLOCKED"
        elif not self.connected:
            state = "CONNECTING"
        elif not self.last_success:
            state = "CONNECTED - WAITING FOR TICKS"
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
            "last_message": self.last_message,
            "symbol_count": len(self.symbols),
            "provider": "MarketQX public WebSocket",
            "venue": "Unverified OTC feed",
            "timeframe": "1m",
            "live_stream": bool(self.last_success),
            "subscribed": sorted(self.subscribed),
            "prices": dict(self.last_prices),
            "note": (
                "No verified ticks means no valid signal. "
                "This is not an official Quotex API."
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
