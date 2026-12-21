#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - MarketQX WebSocket Client
Public live tick feed only.
No automatic trading.
"""

import os
import json
import time
import ssl
import logging
import threading

try:
    import websocket
except ImportError as exc:
    raise ImportError(
        "websocket-client missing. Add websocket-client==1.8.0 "
        "to requirements.txt"
    ) from exc


log = logging.getLogger("MarketQX")

HOST = os.getenv("QX_WS_HOST", "ws2.market-qx.info")
ORIGIN = os.getenv("QX_WS_ORIGIN", "https://market-qx.info")

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


class MarketQX:

    def __init__(
        self,
        ssid="",
        host=HOST,
        origin=ORIGIN,
        verbose=False,
        proxy=""
    ):
        self.ssid = ssid
        self.host = host
        self.origin = origin
        self.verbose = verbose
        self.proxy = proxy or os.getenv("QX_PROXY", "")

        self.url = (
            f"wss://{self.host}/socket.io/"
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

        self.receiver_thread = None
        self.heartbeat_thread = None

        self.pending_event = None

    # -------------------------------------------------
    # CONNECTION
    # -------------------------------------------------

    def _headers(self):
        return {
            "Origin": self.origin,
            "User-Agent": USER_AGENT,
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Accept-Language": "en-US,en;q=0.9"
        }

    def _proxy_options(self):
        if not self.proxy:
            return {}

        scheme = "http"
        address = self.proxy.strip()

        if "://" in address:
            scheme, address = address.split("://", 1)

        auth = None

        if "@" in address:
            credentials, address = address.rsplit("@", 1)
            if ":" in credentials:
                auth = tuple(credentials.split(":", 1))

        if ":" not in address:
            raise ValueError("QX_PROXY must contain host:port")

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

    def connect(self, wait_instruments=30):

        if self.connected and self.ws:
            return True

        self.close()

        self.stop_event.clear()
        self.instruments_ready.clear()
        self.last_error = None

        try:
            self.ws = websocket.create_connection(
                self.url,
                timeout=20,
                header=self._headers(),
                sslopt={
                    "cert_reqs": ssl.CERT_REQUIRED
                },
                **self._proxy_options()
            )

            self.ws.settimeout(3)

            # Engine.IO handshake
            first = self.ws.recv()

            if not str(first).startswith("0"):
                raise RuntimeError(
                    "Invalid Engine.IO handshake: "
                    + str(first)[:150]
                )

            # Socket.IO connect
            self.ws.send("40")

            self.running = True
            self.connected = True

            self.receiver_thread = threading.Thread(
                target=self._receive_loop,
                daemon=True,
                name="MarketQXReceiver"
            )

            self.heartbeat_thread = threading.Thread(
                target=self._heartbeat_loop,
                daemon=True,
                name="MarketQXHeartbeat"
            )

            self.receiver_thread.start()
            self.heartbeat_thread.start()

            # Give server time to send its instrument list.
            self.instruments_ready.wait(
                max(1, float(wait_instruments))
            )

            if self.verbose:
                log.info(
                    "WebSocket connected; instruments=%s",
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

    # -------------------------------------------------
    # SEND / HEARTBEAT
    # -------------------------------------------------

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

    def _heartbeat_loop(self):

        while not self.stop_event.is_set():

            if self.connected:
                self.send('42["tick"]')

            self.stop_event.wait(5)

    # -------------------------------------------------
    # RECEIVE
    # -------------------------------------------------

    def _receive_loop(self):

        while not self.stop_event.is_set():

            try:
                message = self.ws.recv()

                if message is None:
                    continue

                self._dispatch(message)

            except websocket.WebSocketTimeoutException:
                continue

            except Exception as exc:

                if not self.stop_event.is_set():
                    self.last_error = str(exc)[:250]
                    self.connected = False

                break

        self.running = False

    def _dispatch(self, message):

        if isinstance(message, bytes):
            self._handle_binary(message)
            return

        text = str(message).strip()

        if self.verbose:
            log.info("WS: %s", text[:250])

        # Engine.IO ping
        if text == "2":
            self.send("3")
            return

        # Engine.IO close
        if text == "1":
            self.connected = False
            return

        # Socket.IO connection acknowledgement
        if text.startswith("40"):
            self.connected = True
            return

        # Socket.IO event packet
        if text.startswith(("42", "45")):

            start = text.find("[")

            if start < 0:
                return

            try:
                packet = json.loads(text[start:])
            except Exception:
                log.debug("Invalid event JSON")
                return

            if not isinstance(packet, list) or not packet:
                return

            event = packet[0]
            payload = packet[1] if len(packet) > 1 else None

            # Binary Socket.IO event placeholder.
            if (
                isinstance(payload, dict)
                and payload.get("_placeholder")
            ):
                self.pending_event = event
                return

            self.pending_event = None
            self._store(event, payload)

    # -------------------------------------------------
    # BINARY DATA
    # -------------------------------------------------

    def _handle_binary(self, message):

        try:
            body = message

            if body[:1] == b"\x04":
                body = body[1:]

            payload = json.loads(
                body.decode("utf-8", errors="ignore")
            )

            event = self.pending_event
            self.pending_event = None

            self._store(event, payload)

        except Exception:
            log.debug(
                "Binary message decode failed",
                exc_info=True
            )

    # -------------------------------------------------
    # DATA STORAGE
    # -------------------------------------------------

    def _store(self, event, payload):

        if event == "instruments/list":

            if not isinstance(payload, list):
                return

            added = 0

            with self.lock:

                for item in payload:

                    if not isinstance(item, (list, tuple)):
                        continue

                    if len(item) < 2:
                        continue

                    try:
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

                        added += 1

                    except Exception:
                        continue

            if added:
                self.instruments_ready.set()

                log.info(
                    "MarketQX instruments received: %s",
                    added
                )

            return

        if event in (
            "history/list/v2",
            "chart_notification/get"
        ):

            if isinstance(payload, dict):

                asset = payload.get("asset")
                candles = (
                    payload.get("candles")
                    or payload.get("history")
                )

                if asset and isinstance(candles, list):
                    self.history[str(asset)] = candles

            return

        # Live tick payload:
        # [[asset, timestamp, price, direction], ...]

        if isinstance(payload, list):

            for row in payload:

                if not isinstance(row, (list, tuple)):
                    continue

                if len(row) < 3:
                    continue

                try:
                    symbol = str(row[0]).strip()
                    stamp = float(row[1])
                    price = float(row[2])

                    if not symbol or price <= 0:
                        continue

                    if stamp > 100000000000:
                        stamp /= 1000

                    with self.lock:
                        self.last_price[symbol] = price
                        self.last_tick_time[symbol] = stamp

                    callback = self.tick_callback

                    if callback:

                        try:
                            callback(
                                symbol,
                                stamp,
                                price
                            )

                        except Exception:
                            log.exception(
                                "Tick callback failed"
                            )

                except (TypeError, ValueError):
                    continue

    # -------------------------------------------------
    # PUBLIC METHODS
    # -------------------------------------------------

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

        ok1 = self.send(
            '42["instruments/follow",'
            + json.dumps(symbol)
            + ']'
        )

        ok2 = self.send(
            '42["instruments/update",'
            + json.dumps({
                "asset": symbol,
                "period": int(period)
            })
            + ']'
        )

        self.send('42["tick"]')

        return bool(ok1 and ok2)

    def load_history(self, asset, period=60, offset=0):

        # Server-side history generally requires an authenticated SSID.
        if not self.ssid:
            self.last_error = (
                "Historical candles require an authenticated SSID"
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

    def status(self):

        with self.lock:

            return {
                "connected": self.connected,
                "running": self.running,
                "instrument_count": len(self.instruments),
                "symbols": list(self.instruments.keys()),
                "last_price": dict(self.last_price),
                "last_tick_time": dict(
                    self.last_tick_time
                ),
                "last_error": self.last_error,
                "provider": "MarketQX WebSocket",
                "market_type": "Live tick feed"
            }

    # -------------------------------------------------
    # CLOSE
    # -------------------------------------------------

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


# -----------------------------------------------------
# DIRECT TEST
# -----------------------------------------------------

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    client = MarketQX(verbose=True)

    print("Connecting to MarketQX...")

    if not client.connect(wait_instruments=30):

        print("CONNECTION FAILED")
        print(client.last_error)

    else:

        print("CONNECTED")
        print("Instrument count:", len(client.symbols()))

        for symbol in client.symbols():
            print(symbol)

        client.close()
