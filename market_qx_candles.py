#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
MarketQX WebSocket adapter.
Live tick feed for OTC M1 candles.

Requires the actual MarketQX websocket protocol/library.
"""

import os
import time
import threading
import logging

try:
    from websocket import WebSocketApp
except ImportError:
    WebSocketApp = None

HOST = "wss://ws2.market-qx.info/socket.io/?EIO=3&transport=websocket"
ORIGIN = "https://qxbroker.com"

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("MarketQX")


class MarketQX:
    def __init__(self, ssid="", host=HOST, origin=ORIGIN,
                 verbose=False, proxy=""):
        self.ssid = ssid or os.getenv("QX_SSID", "")
        self.host = host
        self.origin = origin
        self.verbose = verbose
        self.proxy = proxy
        self.ws = None
        self.connected = False
        self.callback = None
        self._lock = threading.Lock()
        self._thread = None
        self._stop = threading.Event()
        self._subscriptions = set()

    def on_tick(self, callback):
        self.callback = callback

    def _send(self, message):
        if self.ws and self.connected:
            try:
                self.ws.send(message)
                return True
            except Exception as exc:
                log.warning("Send failed: %s", exc)
        return False

    def _on_open(self, ws):
        self.connected = True
        log.info("MarketQX WebSocket connected")

        # Socket.IO Engine.IO v3 handshake.
        if self.ssid:
            self._send('42["authorization",{"session":"%s"}]' % self.ssid)

        self._send("2")

    def _on_message(self, ws, message):
        if message == "2":
            self._send("3")
            return

        if message.startswith("0"):
            self._send("40")
            return

        if not message.startswith("42"):
            return

        try:
            import json
            payload = json.loads(message[2:])
            if not isinstance(payload, list) or len(payload) < 2:
                return

            event, data = payload[0], payload[1]

            # Different server events may contain market ticks.
            if event not in ("updateStream", "tick", "priceUpdate"):
                return

            if isinstance(data, dict):
                asset = data.get("asset") or data.get("symbol")
                price = data.get("price") or data.get("value")
                timestamp = data.get("time") or data.get("timestamp")
                direction = data.get("direction", 0)
            elif isinstance(data, list) and len(data) >= 2:
                asset, price = data[0], data[1]
                timestamp = data[2] if len(data) > 2 else time.time()
                direction = 0
            else:
                return

            if not asset or price is None:
                return

            timestamp = float(timestamp or time.time())
            if timestamp > 10**12:
                timestamp /= 1000

            if self.callback:
                self.callback(str(asset), timestamp, float(price), direction)

        except Exception as exc:
            if self.verbose:
                log.warning("Message parse error: %s", exc)

    def _on_error(self, ws, error):
        log.error("WebSocket error: %s", error)

    def _on_close(self, ws, code, reason):
        self.connected = False
        log.warning("MarketQX disconnected: %s %s", code, reason)

    def connect(self, wait_instruments=75.0):
        if WebSocketApp is None:
            raise RuntimeError("Install websocket-client")

        self._stop.clear()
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

        def runner():
            options = {}
            if self.proxy:
                options["http_proxy_host"] = self.proxy
            while not self._stop.is_set():
                try:
                    self.ws.run_forever(**options)
                except Exception as exc:
                    log.error("Feed reconnect: %s", exc)
                self.connected = False
                if not self._stop.wait(5):
                    continue

        self._thread = threading.Thread(target=runner, daemon=True)
        self._thread.start()

        deadline = time.time() + float(wait_instruments)
        while time.time() < deadline and not self.connected:
            time.sleep(0.25)

        return self

    def follow(self, asset, period=60):
        key = (str(asset), int(period))
        self._subscriptions.add(key)

        # Subscription event names vary by MarketQX account/protocol.
        # This is a best-effort request, not confirmation of subscription.
        import json
        self._send("42" + json.dumps([
            "sub",
            {"asset": str(asset), "period": int(period)}
        ]))
        return True

    def load_history(self, asset, period=60, offset=0):
        # Historical endpoint/event schema has not been verified.
        # Do not fabricate historical candle data.
        if self.verbose:
            log.warning(
                "Historical candles unavailable: MarketQX history protocol "
                "must be confirmed for %s", asset
            )
        return []

    def close(self):
        self._stop.set()
        self.connected = False
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass