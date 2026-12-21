#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import json
import time
import ssl
import logging
import threading
import websocket

log = logging.getLogger("MarketQX")

HOST = os.getenv("QX_WS_HOST", "ws2.market-qx.info")
ORIGIN = os.getenv("QX_WS_ORIGIN", "https://market-qx.info")


def timestamp(value=None):
    if value is None:
        return int(time.time())
    value = float(value)
    if value > 100000000000:
        value /= 1000
    return int(value)


class MarketQX:

    def __init__(self, ssid="", host=HOST, origin=ORIGIN,
                 verbose=False, proxy=""):

        self.ssid = ssid
        self.host = host
        self.origin = origin
        self.verbose = verbose
        self.proxy = proxy or os.getenv("QX_PROXY", "")

        self.url = (
            f"wss://{host}/socket.io/"
            "?EIO=3&transport=websocket"
        )

        self.ws = None
        self.connected = False
        self.running = False

        self.instruments = {}
        self.last_price = {}
        self.last_tick_time = {}
        self.history = {}

        self.last_error = None
        self.tick_callback = None

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.instruments_ready = threading.Event()

        self.pending_event = None
        self.receiver_thread = None
        self.heartbeat_thread = None

    # ---------------- PROXY ----------------

    def _proxy_options(self):

        if not self.proxy:
            return {}

        address = self.proxy.strip()
        scheme = "http"

        if "://" in address:
            scheme, address = address.split("://", 1)

        auth = None

        if "@" in address:
            credentials, address = address.rsplit("@", 1)
            if ":" in credentials:
                auth = tuple(credentials.split(":", 1))

        if ":" not in address:
            raise ValueError("Invalid QX_PROXY")

        host, port = address.rsplit(":", 1)

        options = {
            "http_proxy_host": host,
            "http_proxy_port": int(port)
        }

        if scheme.startswith("socks"):
            options["proxy_type"] = scheme

        if auth:
            options["http_proxy_auth"] = auth

        return options

    # ---------------- CONNECT ----------------

    def connect(self, wait_instruments=30):

        if self.connected and self.ws:
            return True

        self.close()

        self.stop_event.clear()
        self.instruments_ready.clear()
        self.pending_event = None
        self.last_error = None

        try:

            self.ws = websocket.create_connection(
                self.url,
                timeout=20,
                header={
                    "Origin": self.origin,
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 Chrome/131.0 Safari/537.36"
                    ),
                    "Cache-Control": "no-cache",
                    "Pragma": "no-cache"
                },
                sslopt={
                    "cert_reqs": ssl.CERT_REQUIRED
                },
                **self._proxy_options()
            )

            self.ws.settimeout(5)

            # Engine.IO handshake
            first = self.ws.recv()

            if not str(first).startswith("0"):
                raise RuntimeError(
                    "Engine.IO handshake failed: " + str(first)[:150]
                )

            # Socket.IO acknowledgement
            second = self.ws.recv()

            if not str(second).startswith("40"):
                raise RuntimeError(
                    "Socket.IO acknowledgement failed: "
                    + str(second)[:150]
                )

            self.connected = True
            self.running = True

            self.receiver_thread = threading.Thread(
                target=self._receive_loop,
                daemon=True
            )

            self.heartbeat_thread = threading.Thread(
                target=self._heartbeat_loop,
                daemon=True
            )

            self.receiver_thread.start()
            self.heartbeat_thread.start()

            # Wait for the server's binary instrument list.
            if wait_instruments:
                self.instruments_ready.wait(
                    float(wait_instruments)
                )

            if not self.instruments:
                self.last_error = (
                    self.last_error
                    or "Connected, but instrument list not received"
                )
                log.warning(self.last_error)

            log.info(
                "MarketQX connected. Instruments: %s",
                len(self.instruments)
            )

            return True

        except Exception as exc:

            self.last_error = str(exc)[:300]
            self.connected = False
            self.running = False

            log.exception("MarketQX connection failed")

            try:
                if self.ws:
                    self.ws.close()
            except Exception:
                pass

            self.ws = None
            return False

    # ---------------- SEND ----------------

    def send(self, message):

        if not self.ws or not self.connected:
            return False

        try:
            self.ws.send(message)
            return True

        except Exception as exc:
            self.last_error = str(exc)[:250]
            self.connected = False
            return False

    # ---------------- HEARTBEAT ----------------

    def _heartbeat_loop(self):

        while not self.stop_event.is_set():

            if self.connected:
                self.send('42["tick"]')

            self.stop_event.wait(5)

    # ---------------- RECEIVE ----------------

    def _receive_loop(self):

        while not self.stop_event.is_set():

            try:
                message = self.ws.recv()
                if message is not None:
                    self._dispatch(message)

            except websocket.WebSocketTimeoutException:
                continue

            except Exception as exc:

                if not self.stop_event.is_set():
                    self.last_error = str(exc)[:250]
                    self.connected = False

                break

        self.running = False

    # ---------------- DISPATCH ----------------

    def _dispatch(self, message):

        if self.verbose:
            log.info("RAW: %s", str(message)[:250])

        # Binary attachment follows a 45- event.
        if isinstance(message, bytes):
            self._handle_binary(message)
            return

        text = str(message).strip()

        if text == "2":
            self.send("3")
            return

        if text == "1":
            self.connected = False
            return

        if text.startswith("40"):
            self.connected = True
            return

        if not text.startswith(("42", "45")):
            return

        start = text.find("[")
        if start < 0:
            return

        try:
            packet = json.loads(text[start:])
        except Exception:
            log.warning("Could not decode Socket.IO event")
            return

        if not isinstance(packet, list) or not packet:
            return

        event = packet[0]
        payload = packet[1] if len(packet) > 1 else None

        # Save event name until binary attachment arrives.
        if (
            isinstance(payload, dict)
            and payload.get("_placeholder")
        ):
            self.pending_event = event
            return

        self.pending_event = None
        self._store(event, payload)

    # ---------------- BINARY ----------------

    def _handle_binary(self, message):

        try:

            body = message

            if body[:1] == b"\x04":
                body = body[1:]

            data = json.loads(
                body.decode("utf-8", errors="ignore")
            )

            event = self.pending_event
            self.pending_event = None

            self._store(event, data)

        except Exception:
            log.exception("Binary data decode failed")

    # ---------------- STORE ----------------

    def _store(self, event, payload):

        if event == "instruments/list":

            if not isinstance(payload, list):
                return

            count = 0

            with self.lock:

                for item in payload:

                    if not isinstance(item, (list, tuple)):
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

                    count += 1

            if count:
                self.instruments_ready.set()

            log.info(
                "Instrument list received: %s",
                count
            )
            return

        if event in (
            "history/list/v2",
            "history/load",
            "chart_notification/get"
        ):

            if isinstance(payload, dict):

                asset = payload.get("asset")
                candles = (
                    payload.get("candles")
                    or payload.get("history")
                    or payload.get("data")
                )

                if asset and isinstance(candles, list):
                    self.history[str(asset)] = candles

            return

        # Live tick data
        if isinstance(payload, list):

            for row in payload:

                if not isinstance(row, (list, tuple)):
                    continue

                if len(row) < 3:
                    continue

                try:

                    symbol = str(row[0]).strip()
                    stamp = timestamp(row[1])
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

                except (ValueError, TypeError):
                    continue

                except Exception:
                    log.exception("Tick callback error")

    # ---------------- CALLBACK ----------------

    def on_tick(self, callback):
        self.tick_callback = callback

    # ---------------- SYMBOLS ----------------

    def symbols(self):
        with self.lock:
            return list(self.instruments.keys())

    # ---------------- FOLLOW ----------------

    def follow(self, symbol, period=60):

        symbol = str(symbol).strip()

        if not symbol:
            return False

        if symbol not in self.instruments:
            self.last_error = "Instrument not found: " + symbol
            return False

        first = self.send(
            '42["instruments/follow",'
            + json.dumps(symbol)
            + ']'
        )

        second = self.send(
            '42["instruments/update",'
            + json.dumps({
                "asset": symbol,
                "period": int(period)
            })
            + ']'
        )

        self.send('42["tick"]')

        return bool(first and second)

    # ---------------- HISTORY ----------------

    def load_history(self, asset, period=60, offset=0):

        if not self.ssid:
            self.last_error = (
                "Historical candles require authenticated SSID"
            )
            return False

        return self.send(
            '42["history/load",'
            + json.dumps({
                "asset": str(asset),
                "index": 0,
                "offset": int(offset),
                "period": int(period),
                "time": int(time.time())
            })
            + ']'
        )

    # ---------------- STATUS ----------------

    def status(self):

        with self.lock:
            return {
                "connected": self.connected,
                "running": self.running,
                "instrument_count": len(self.instruments),
                "symbols": list(self.instruments.keys()),
                "last_price": dict(self.last_price),
                "last_tick_time": dict(self.last_tick_time),
                "last_error": self.last_error,
                "provider": "MarketQX WebSocket",
                "market_type": "Live tick feed"
            }

    # ---------------- CLOSE ----------------

    def close(self):

        self.stop_event.set()
        self.running = False
        self.connected = False

        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass

        self.ws = None


# ---------------- TEST ----------------

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    client = MarketQX(verbose=True)

    print("Connecting...")

    if client.connect(wait_instruments=30):

        print("Connected:", client.connected)
        print("Instrument count:", len(client.symbols()))

        for symbol in client.symbols():
            print(symbol)

        def show_tick(asset, stamp, price):
            print(
                "LIVE TICK:",
                asset,
                timestamp(stamp),
                price
            )

        client.on_tick(show_tick)

        # Test one actual symbol only.
        symbols = client.symbols()

        if symbols:
            client.follow(symbols[0], 60)
            print("Following:", symbols[0])

        else:
            print("No instrument list received.")

        try:
            while client.connected:
                time.sleep(2)
        except KeyboardInterrupt:
            pass

    else:
        print("CONNECTION FAILED:", client.last_error)

    client.close()
