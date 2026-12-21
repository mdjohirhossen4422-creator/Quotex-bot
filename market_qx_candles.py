#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - Quotex public live market feed
Live ticks only. No trading or account actions.
"""

import json
import os
import ssl
import time
import threading
import logging

import websocket

log = logging.getLogger("MarketQX")

HOST = os.getenv("QX_WS_HOST", "ws2.market-qx.info")
ORIGIN = os.getenv("QX_WS_ORIGIN", "https://market-qx.info")


class MarketQX:
    def __init__(self, verbose=False):
        self.url = (
            f"wss://{HOST}/socket.io/"
            "?EIO=3&transport=websocket"
        )

        self.verbose = verbose
        self.ws = None
        self.running = False
        self.connected = False

        self.instruments = {}
        self.last_price = {}
        self.last_tick_time = {}

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.receiver = None
        self.heartbeat = None
        self.tick_callback = None
        self.last_error = None

    def connect(self, wait_instruments=30):
        if self.connected:
            return True

        self.stop_event.clear()
        self.last_error = None

        try:
            self.ws = websocket.create_connection(
                self.url,
                timeout=20,
                header={
                    "Origin": ORIGIN,
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; "
                        "Win64; x64) AppleWebKit/537.36 "
                        "Chrome/131.0 Safari/537.36"
                    ),
                    "Cache-Control": "no-cache",
                    "Pragma": "no-cache",
                },
                sslopt={
                    "cert_reqs": ssl.CERT_REQUIRED
                }
            )

            self.ws.settimeout(3)

            # Engine.IO open frame
            first = self.ws.recv()

            if not str(first).startswith("0"):
                raise RuntimeError(
                    "Unexpected Engine.IO handshake"
                )

            # Socket.IO connect
            self.ws.send("40")

            self.receiver = threading.Thread(
                target=self._receive_loop,
                daemon=True
            )
            self.receiver.start()

            self.heartbeat = threading.Thread(
                target=self._heartbeat_loop,
                daemon=True
            )
            self.heartbeat.start()

            self.running = True

            deadline = time.time() + wait_instruments

            while time.time() < deadline:
                if self.instruments:
                    self.connected = True
                    return True

                if self.last_error:
                    break

                time.sleep(0.25)

            if not self.instruments:
                log.warning(
                    "Instrument list not received yet"
                )

            self.connected = True
            return True

        except Exception as exc:
            self.last_error = str(exc)[:250]
            self.connected = False
            self.running = False
            log.exception("WebSocket connection failed")
            return False

    def send(self, message):
        if not self.ws:
            return False

        try:
            self.ws.send(message)
            return True
        except Exception as exc:
            self.last_error = str(exc)[:250]
            return False

    def _heartbeat_loop(self):
        while not self.stop_event.is_set():
            self.send('42["tick"]')
            self.stop_event.wait(5)

    def _receive_loop(self):
        while not self.stop_event.is_set():
            try:
                message = self.ws.recv()
                self._dispatch(message)

            except websocket.WebSocketTimeoutException:
                continue

            except Exception as exc:
                if not self.stop_event.is_set():
                    self.last_error = str(exc)[:250]
                    self.connected = False
                break

    def _dispatch(self, message):
        if isinstance(message, bytes):
            self._handle_binary(message)
            return

        text = str(message).strip()

        if self.verbose:
            log.info("WS: %s", text[:250])

        # Engine.IO ping -> pong
        if text == "2":
            self.send("3")
            return

        if text.startswith("0"):
            return

        if text.startswith("40"):
            self.connected = True
            return

        if not text.startswith(("42", "45")):
            return

        try:
            start = text.find("[")
            if start < 0:
                return

            packet = json.loads(text[start:])

            if not isinstance(packet, list) or not packet:
                return

            event = packet[0]
            payload = (
                packet[1]
                if len(packet) > 1
                else None
            )

            self._store(event, payload)

        except Exception:
            log.debug(
                "Unable to decode WS message",
                exc_info=True
            )

    def _handle_binary(self, message):
        try:
            body = (
                message[1:]
                if message[:1] == b"\x04"
                else message
            )

            payload = json.loads(
                body.decode("utf-8", "ignore")
            )

            self._store(None, payload)

        except Exception:
            log.debug(
                "Unable to decode binary tick",
                exc_info=True
            )

    def _store(self, event, payload):
        if event == "instruments/list":
            if not isinstance(payload, list):
                return

            with self.lock:
                for item in payload:
                    if not isinstance(item, list):
                        continue

                    if len(item) < 2:
                        continue

                    symbol = str(item[1]).strip()

                    if not symbol:
                        continue

                    self.instruments[symbol] = {
                        "id": item[0],
                        "symbol": symbol,
                        "name": (
                            str(item[2])
                            if len(item) > 2
                            else symbol
                        ),
                        "type": (
                            item[3]
                            if len(item) > 3
                            else None
                        )
                    }

            return

        # Live ticks: [[symbol, timestamp, price, direction]]
        if (
            isinstance(payload, list)
            and payload
            and isinstance(payload[0], list)
        ):
            for row in payload:
                if len(row) < 3:
                    continue

                try:
                    symbol = str(row[0]).strip()
                    stamp = float(row[1])
                    price = float(row[2])

                    if not symbol or price <= 0:
                        continue

                    with self.lock:
                        self.last_price[symbol] = price
                        self.last_tick_time[symbol] = stamp

                    if self.tick_callback:
                        self.tick_callback(
                            symbol,
                            stamp,
                            price
                        )

                except (TypeError, ValueError):
                    continue

    def on_tick(self, callback):
        self.tick_callback = callback

    def symbols(self):
        with self.lock:
            return list(self.instruments.keys())

    def follow(self, symbol, period=60):
        symbol = str(symbol).strip()

        if not symbol:
            return False

        if symbol not in self.instruments:
            log.warning(
                "Instrument not found: %s",
                symbol
            )
            return False

        self.send(
            '42["instruments/follow",'
            + json.dumps(symbol)
            + ']'
        )

        self.send(
            '42["instruments/update",'
            + json.dumps({
                "asset": symbol,
                "period": int(period)
            })
            + ']'
        )

        self.send('42["tick"]')
        return True

    def status(self):
        with self.lock:
            return {
                "connected": self.connected,
                "instrument_count": len(
                    self.instruments
                ),
                "symbols": list(
                    self.instruments.keys()
                ),
                "last_price": dict(
                    self.last_price
                ),
                "last_tick_time": dict(
                    self.last_tick_time
                ),
                "last_error": self.last_error,
                "provider": "Quotex public WebSocket",
                "market_type": "Live tick feed"
            }

    def close(self):
        self.stop_event.set()
        self.running = False
        self.connected = False

        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    client = MarketQX(verbose=True)

    if not client.connect():
        print("CONNECTION FAILED:", client.last_error)
    else:
        print("INSTRUMENTS:", len(client.symbols()))

        for symbol in client.symbols():
            print(symbol, client.instruments[symbol])

        client.close()