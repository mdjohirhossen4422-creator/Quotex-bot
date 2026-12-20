#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import json
import time
import threading
import logging

try:
    from websocket import WebSocketApp
except ImportError:
    WebSocketApp = None

HOST = "wss://ws2.market-qx.info/socket.io/?EIO=3&transport=websocket"
ORIGIN = "https://qxbroker.com"

log = logging.getLogger("MarketQX")


class MarketQX:

    def __init__(self, ssid="", host=HOST, origin=ORIGIN,
                 verbose=True, proxy=""):

        self.ssid = ssid or os.getenv("QX_SSID", "")
        self.host = host
        self.origin = origin
        self.verbose = verbose
        self.proxy = proxy

        self.ws = None
        self.connected = False
        self.transport_connected = False
        self.callback = None

        self._thread = None
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._lock = threading.RLock()
        self._subscriptions = set()

        self.ticks_received = 0
        self.last_tick = None
        self.last_event = None
        self.last_error = None

    def on_tick(self, callback):
        self.callback = callback

    def _send(self, message):

        with self._lock:
            ws = self.ws
            ready = self.connected

        if not ws or not ready:
            return False

        try:
            ws.send(message)
            return True
        except Exception as exc:
            self.last_error = str(exc)
            log.warning("SEND ERROR: %s", exc)
            return False

    def _on_open(self, ws):

        self.transport_connected = True
        log.info("WebSocket transport opened")

        # Engine.IO v3 heartbeat
        log.info("Waiting for Socket.IO namespace handshake")

    def _on_message(self, ws, message):

        try:

            if message == "2":
                ws.send("3")
                return

            if message.startswith("0"):

                # Engine.IO open packet
                log.info("Engine.IO handshake received")

                ws.send("40")
                return

            if message == "40" or message.startswith("40{"):

                self.connected = True
                self._ready.set()

                log.info("Socket.IO namespace connected")

                if self.ssid:
                    auth = [
                        "authorization",
                        {"session": self.ssid}
                    ]

                    self._send("42" + json.dumps(auth))

                # Re-request subscriptions after reconnect.
                for asset, period in list(self._subscriptions):
                    self._send_subscription(asset, period)

                return

            if message.startswith("41"):
                self.connected = False
                log.warning("Socket.IO namespace disconnected")
                return

            if not message.startswith("42"):
                return

            payload = json.loads(message[2:])

            if not isinstance(payload, list) or len(payload) < 2:
                return

            event, data = payload[0], payload[1]
            self.last_event = str(event)

            if event not in (
                "updateStream",
                "tick",
                "priceUpdate"
            ):

                if self.verbose:
                    log.debug("Other Socket.IO event: %s", event)

                return

            self._parse_tick(data)

        except Exception as exc:

            self.last_error = str(exc)

            if self.verbose:
                log.exception("MESSAGE ERROR: %s", exc)

    def _parse_tick(self, data):

        if isinstance(data, dict):

            asset = (
                data.get("asset")
                or data.get("symbol")
                or data.get("active")
            )

            price = (
                data.get("price")
                or data.get("value")
                or data.get("close")
            )

            timestamp = (
                data.get("time")
                or data.get("timestamp")
                or time.time()
            )

            direction = data.get("direction", 0)

        elif isinstance(data, list) and len(data) >= 2:

            asset = data[0]
            price = data[1]
            timestamp = data[2] if len(data) > 2 else time.time()
            direction = 0

        else:
            return

        if not asset or price is None:
            return

        price = float(price)

        if price <= 0:
            return

        timestamp = float(timestamp)

        if timestamp > 10**12:
            timestamp /= 1000

        self.ticks_received += 1
        self.last_tick = time.time()

        if self.callback:
            self.callback(
                str(asset),
                timestamp,
                price,
                direction
            )

        if self.ticks_received == 1:
            log.info("FIRST LIVE TICK: %s %.8f", asset, price)

        elif self.ticks_received % 100 == 0:
            log.info("LIVE TICKS RECEIVED: %s", self.ticks_received)

    def _on_error(self, ws, error):

        self.last_error = str(error)
        log.error("WEBSOCKET ERROR: %s", error)

    def _on_close(self, ws, code, reason):

        self.connected = False
        self.transport_connected = False
        self._ready.clear()

        log.warning("WEBSOCKET CLOSED: %s %s", code, reason)

    def connect(self, wait_instruments=45):

        if WebSocketApp is None:
            raise RuntimeError(
                "websocket-client missing. Install requirements."
            )

        self._stop.clear()

        def runner():

            while not self._stop.is_set():

                try:

                    self.ws = WebSocketApp(
                        self.host,
                        header=[
                            "Origin: " + self.origin,
                            "User-Agent: Mozilla/5.0"
                        ],
                        on_open=self._on_open,
                        on_message=self._on_message,
                        on_error=self._on_error,
                        on_close=self._on_close
                    )

                    options = {
                        "ping_interval": 0
                    }

                    if self.proxy:
                        options["http_proxy_host"] = self.proxy

                    self.ws.run_forever(**options)

                except Exception as exc:

                    self.last_error = str(exc)
                    log.exception("WEBSOCKET RUN ERROR")

                self.connected = False
                self.transport_connected = False
                self._ready.clear()

                if not self._stop.wait(5):
                    continue

        self._thread = threading.Thread(
            target=runner,
            daemon=True
        )

        self._thread.start()

        self._ready.wait(timeout=float(wait_instruments))

        if not self.connected:
            log.warning(
                "Socket.IO connection not confirmed within timeout"
            )

        return self

    def _send_subscription(self, asset, period):

        message = "42" + json.dumps([
            "sub",
            {
                "asset": str(asset),
                "period": int(period)
            }
        ])

        return self._send(message)

    def follow(self, asset, period=60):

        key = (str(asset), int(period))

        self._subscriptions.add(key)

        if not self.connected:
            log.warning("SUBSCRIPTION PENDING: %s", asset)
            return False

        result = self._send_subscription(asset, period)

        log.info(
            "SUBSCRIPTION REQUEST: %s M1 sent=%s",
            asset,
            result
        )

        return result

    def load_history(self, asset, period=60, offset=0):
        log.warning(
            "Historical data protocol not verified for %s",
            asset
        )
        return []

    def status(self):

        return {
            "connected": self.connected,
            "transport_connected": self.transport_connected,
            "ticks_received": self.ticks_received,
            "last_tick": self.last_tick,
            "last_event": self.last_event,
            "last_error": self.last_error,
            "subscriptions": list(self._subscriptions)
        }

    def close(self):

        self._stop.set()
        self.connected = False
        self.transport_connected = False

        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass