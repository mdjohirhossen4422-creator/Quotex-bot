#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX MARKETQX FEED ENGINE
M1 OTC live ticks + historical candle receiver.

Signal-only.
No broker login automation.
No auto trading.
"""

from __future__ import annotations

import base64
import json
import os
import ssl
import threading
import time
import traceback

from collections import OrderedDict, deque
from decimal import Decimal, InvalidOperation
from typing import Callable, Optional

import websocket


# =========================================================
# BASIC HELPERS
# =========================================================

def finite_positive(value):
    try:
        n = float(value)
        if 0 < n < float("inf") and n == n:
            return n
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def normalize_timestamp(value):
    try:
        ts = float(value)

        if ts > 100_000_000_000:
            ts /= 1000.0

        if ts <= 0:
            return None

        return ts

    except (TypeError, ValueError, OverflowError):
        return None


def decode_tick_row(row):

    if not isinstance(row, (list, tuple)):
        return None

    if len(row) < 4 or not isinstance(row[0], str):
        return None

    asset = row[0].strip()
    ts = normalize_timestamp(row[1])

    if not asset or ts is None:
        return None

    price = None
    direction = 0

    if len(row) == 4:

        price = finite_positive(row[2])
        direction = row[3]

    elif len(row) == 5:

        try:
            whole = int(row[2])
            fraction = int(row[3])

            if fraction < 0:
                return None

            price = finite_positive(
                Decimal(f"{whole}.{fraction}")
            )

            direction = row[4]

        except (
            TypeError,
            ValueError,
            InvalidOperation
        ):
            return None

    else:

        try:
            whole = int(row[3])
            fraction = int(row[4])

            if fraction < 0:
                return None

            price = finite_positive(
                Decimal(f"{whole}.{fraction}")
            )

            direction = row[5]

        except (
            TypeError,
            ValueError,
            InvalidOperation
        ):
            price = finite_positive(row[2])
            direction = row[3]

    if price is None:
        return None

    return asset, ts, price, direction


def normalize_candle(row):

    if isinstance(row, dict):

        ts = (
            row.get("timestamp")
            or row.get("time")
            or row.get("ts")
            or row.get("at")
        )

        try:
            o = finite_positive(row.get("open"))
            c = finite_positive(row.get("close"))
            h = finite_positive(row.get("high"))
            l = finite_positive(row.get("low"))

            ts = normalize_timestamp(ts)

            if None in (ts, o, c, h, l):
                return None

            return [
                int(ts),
                o,
                c,
                h,
                l
            ]

        except Exception:
            return None

    if isinstance(row, (list, tuple)) and len(row) >= 5:

        try:
            ts = normalize_timestamp(row[0])

            o = finite_positive(row[1])
            c = finite_positive(row[2])
            h = finite_positive(row[3])
            l = finite_positive(row[4])

            if None in (ts, o, c, h, l):
                return None

            return [
                int(ts),
                o,
                c,
                h,
                l
            ]

        except Exception:
            return None

    return None


# =========================================================
# CANDLE BUILDER
# =========================================================

class CandleBuilder:

    def __init__(
        self,
        period,
        on_closed: Optional[Callable] = None,
        maxlen=600
    ):

        self.period = int(period)

        if self.period <= 0:
            raise ValueError("Invalid candle period")

        self.candles = OrderedDict()
        self.maxlen = int(maxlen)

        self.on_closed = on_closed
        self.lock = threading.RLock()

    def add(self, ts, price):

        ts = normalize_timestamp(ts)
        price = finite_positive(price)

        if ts is None or price is None:
            return None

        bucket = int(ts // self.period) * self.period

        with self.lock:

            current = self.candles.get(bucket)

            if current is None:

                old_rows = []

                for old_bucket in list(self.candles.keys()):

                    if old_bucket < bucket:
                        old_rows.append(
                            self.candles.pop(old_bucket)
                        )
                    else:
                        break

                for row in old_rows:

                    if self.on_closed:

                        try:
                            self.on_closed(list(row))

                        except Exception:
                            traceback.print_exc()

                current = [
                    bucket,
                    price,
                    price,
                    price,
                    price
                ]

                self.candles[bucket] = current

                while len(self.candles) > self.maxlen:
                    self.candles.popitem(last=False)

            else:

                current[2] = price
                current[3] = max(current[3], price)
                current[4] = min(current[4], price)

            return list(current)

    @property
    def closed(self):

        with self.lock:
            rows = list(self.candles.values())
            return [list(x) for x in rows[:-1]]

    @property
    def forming(self):

        with self.lock:
            rows = list(self.candles.values())
            return list(rows[-1]) if rows else None


# =========================================================
# MARKET QX
# =========================================================

class MarketQX:

    HOST = "ws2.market-qx.info"
    ORIGIN = "https://market-qx.info"

    HISTORY_EVENTS = {
        "history/load",
        "history/list/v2",
        "history/list",
        "history",
        "chart_notification/get",
        "chart_notification",
        "candles",
        "candle",
        "history/data",
        "history/response"
    }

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
        self.verbose = bool(verbose)

        self.proxy = proxy or os.environ.get(
            "QX_PROXY", ""
        )

        self.url = (
            f"wss://{self.host}/socket.io/"
            "?EIO=3&transport=websocket"
        )

        self.instruments = {}
        self.history = {}
        self.last_price = {}

        self.instruments_ready = threading.Event()

        self._ws = None
        self._stop = threading.Event()

        self._pending = None
        self._tick_cb = None

        self.connected = False

        self._send_lock = threading.Lock()
        self._history_lock = threading.RLock()

        self._recv_thread = None
        self._ping_thread = None

        self.history_responses = 0
        self.history_rows = 0
        self.history_errors = 0
        self.history_requests = 0

        self._requested_assets = set()
        self._last_history_request = {}

    # -----------------------------------------------------

    def _headers(self):

        return {
            "Accept-Encoding": "gzip, deflate, br",
            "Accept-Language": "en-US,en;q=0.9",
            "Cache-Control": "no-cache",
            "Connection": "Upgrade",
            "Host": self.host,
            "Origin": self.origin,
            "Pragma": "no-cache",
            "Sec-WebSocket-Version": "13",
            "Upgrade": "websocket",
            "Sec-WebSocket-Key": base64.b64encode(
                os.urandom(16)
            ).decode("ascii"),
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0 Safari/537.36"
            )
        }

    # -----------------------------------------------------

    def _proxy_options(self):

        proxy = self.proxy.strip()

        if not proxy:
            return {}

        scheme = "http"

        if "://" in proxy:
            scheme, proxy = proxy.split("://", 1)

        auth = None

        if "@" in proxy:

            credentials, proxy = proxy.rsplit("@", 1)

            if ":" in credentials:
                auth = tuple(credentials.split(":", 1))

        if ":" not in proxy:
            raise ValueError("QX_PROXY must be host:port")

        host, port = proxy.rsplit(":", 1)

        options = {
            "http_proxy_host": host,
            "http_proxy_port": int(port)
        }

        if scheme.startswith("socks"):
            options["proxy_type"] = scheme

        if auth:
            options["http_proxy_auth"] = auth

        return options

    # -----------------------------------------------------

    def connect(self, wait_instruments=75.0):

        self._stop.clear()

        print(
            "MARKETQX CONNECTING:",
            self.url,
            flush=True
        )

        self._ws = websocket.create_connection(
            self.url,
            header=self._headers(),
            timeout=20,
            sslopt={
                "cert_reqs": ssl.CERT_REQUIRED
            },
            **self._proxy_options()
        )

        self._ws.settimeout(3)

        first = self._ws.recv()
        second = self._ws.recv()

        if self.verbose:

            print(
                "MARKETQX HANDSHAKE:",
                repr(first)[:200],
                repr(second)[:200],
                flush=True
            )

        self.connected = True

        self._recv_thread = threading.Thread(
            target=self._recv_loop,
            daemon=True,
            name="marketqx-receiver"
        )

        self._recv_thread.start()

        self._ping_thread = threading.Thread(
            target=self._keepalive,
            daemon=True,
            name="marketqx-keepalive"
        )

        self._ping_thread.start()

        if self.ssid:

            auth = {
                "session": self.ssid,
                "isDemo": 1,
                "tournamentId": 0,
                "isFastHistory": True
            }

            self.send(
                '42["authorization",'
                + json.dumps(auth)
                + "]"
            )

            print(
                "MARKETQX AUTH REQUEST SENT",
                flush=True
            )

        if wait_instruments:

            self.instruments_ready.wait(
                float(wait_instruments)
            )

        print(
            "MARKETQX CONNECTED:",
            self.connected,
            "instruments=",
            len(self.instruments),
            flush=True
        )

        return self

    # -----------------------------------------------------

    def send(self, message):

        if self._ws is None or self._stop.is_set():
            return False

        with self._send_lock:
            self._ws.send(message)

        return True

    # -----------------------------------------------------

    def _keepalive(self):

        while not self._stop.wait(5):

            try:
                self.send('42["tick"]')

            except Exception as exc:

                if not self._stop.is_set():

                    print(
                        "MARKETQX KEEPALIVE ERROR:",
                        repr(exc),
                        flush=True
                    )

    # -----------------------------------------------------

    def _recv_loop(self):

        while not self._stop.is_set():

            try:

                message = self._ws.recv()

                if message is not None:
                    self._dispatch(message)

            except websocket.WebSocketTimeoutException:
                continue

            except Exception as exc:

                if not self._stop.is_set():

                    self.connected = False

                    print(
                        "MARKETQX RECEIVE ERROR:",
                        repr(exc),
                        flush=True
                    )

                time.sleep(0.5)

    # =====================================================
    # SOCKET.IO DISPATCH
    # =====================================================

    def _dispatch(self, message):

        if self.verbose:

            print(
                "RAW:",
                repr(message)[:500],
                flush=True
            )

        # Binary attachment.
        if isinstance(message, bytes):

            body = (
                message[1:]
                if message[:1] == b"\x04"
                else message
            )

            try:

                data = json.loads(
                    body.decode("utf-8")
                )

            except (
                UnicodeDecodeError,
                json.JSONDecodeError
            ):

                if self.verbose:

                    print(
                        "BINARY JSON DECODE FAILED:",
                        repr(message)[:250],
                        flush=True
                    )

                return

            event = self._pending
            self._pending = None

            if self.verbose:

                print(
                    "BINARY ATTACHMENT EVENT:",
                    repr(event),
                    flush=True
                )

            self._store(event, data)
            return

        text = str(message).strip()

        if text == "2":

            try:
                self.send("3")
            except Exception:
                pass

            return

        if not (
            text.startswith("42")
            or text.startswith("45")
        ):
            return

        try:

            payload = json.loads(
                text[text.find("["):]
            )

        except (ValueError, TypeError):

            if self.verbose:

                print(
                    "SOCKET EVENT JSON ERROR:",
                    repr(text)[:300],
                    flush=True
                )

            return

        if not isinstance(payload, list) or not payload:
            return

        event = payload[0]

        if not isinstance(event, str):
            return

        self._pending = event

        if len(payload) < 2:
            return

        data = payload[1]

        if (
            isinstance(data, dict)
            and data.get("_placeholder")
        ):

            if self.verbose:

                print(
                    "BINARY PLACEHOLDER:",
                    event,
                    repr(data),
                    flush=True
                )

            return

        self._pending = None

        self._store(event, data)

    # =====================================================
    # ASSET RESOLUTION
    # =====================================================

    def _resolve_asset(self, value):

        if value is None:
            return None

        value = str(value)

        if value in self.instruments:
            return value

        for symbol, info in self.instruments.items():

            if str(info.get("id")) == value:
                return symbol

        return value

    # =====================================================
    # HISTORY PARSER
    # =====================================================

    def _is_history_event(self, event):

        if not isinstance(event, str):
            return False

        event_lower = event.lower()

        if event in self.HISTORY_EVENTS:
            return True

        return (
            "history" in event_lower
            or "candle" in event_lower
            or "chart_notification" in event_lower
        )

    # -----------------------------------------------------

    def _find_rows(self, data):

        if isinstance(data, list):

            if data and all(
                normalize_candle(row) is not None
                for row in data
            ):
                return data

            return None

        if not isinstance(data, dict):
            return None

        keys = (
            "candles",
            "history",
            "data",
            "result",
            "items",
            "rows",
            "records",
            "quotes"
        )

        for key in keys:

            value = data.get(key)

            if isinstance(value, list):

                found = self._find_rows(value)

                if found is not None:
                    return found

            elif isinstance(value, dict):

                found = self._find_rows(value)

                if found is not None:
                    return found

        return None

    # -----------------------------------------------------

    def _find_asset(self, data):

        if not isinstance(data, dict):
            return None

        keys = (
            "asset",
            "symbol",
            "active",
            "instrument",
            "name",
            "ticker"
        )

        for key in keys:

            value = data.get(key)

            if value is not None and not isinstance(value, (dict, list)):
                return self._resolve_asset(value)

        for key in (
            "data",
            "result",
            "history",
            "payload"
        ):

            value = data.get(key)

            if isinstance(value, dict):

                asset = self._find_asset(value)

                if asset:
                    return asset

        return None

    # -----------------------------------------------------

    def _extract_history(self, event, data):

        if not self._is_history_event(event):
            return

        print(
            "HISTORY EVENT RECEIVED:",
            repr(event),
            flush=True
        )

        if self.verbose:

            print(
                "HISTORY RAW DATA:",
                repr(data)[:1200],
                flush=True
            )

        asset = self._find_asset(data)
        rows = self._find_rows(data)

        # Some servers return [asset, rows].
        if (
            isinstance(data, (list, tuple))
            and len(data) >= 2
            and isinstance(data[0], (str, int))
            and isinstance(data[1], list)
        ):

            asset = self._resolve_asset(data[0])
            rows = data[1]

        if not isinstance(rows, list):

            self.history_errors += 1

            print(
                "HISTORY FORMAT NOT RECOGNIZED:",
                repr(event),
                "data=",
                repr(data)[:800],
                flush=True
            )

            return

        if not asset:

            print(
                "HISTORY RESPONSE WITHOUT ASSET:",
                repr(event),
                "rows=",
                len(rows),
                flush=True
            )

            # Do not guess which of the 62 assets owns these candles.
            return

        valid = []

        for row in rows:

            candle = normalize_candle(row)

            if candle is not None:
                valid.append(candle)

        if not valid:

            print(
                "HISTORY HAS NO VALID CANDLES:",
                asset,
                "rows=",
                len(rows),
                flush=True
            )

            return

        with self._history_lock:

            old = self.history.get(asset, [])

            combined = {}

            for row in old + valid:

                candle = normalize_candle(row)

                if candle is not None:
                    combined[candle[0]] = candle

            result = [
                combined[key]
                for key in sorted(combined)
            ]

            self.history[asset] = result[-1000:]

            total = len(self.history[asset])

            self.history_responses += 1
            self.history_rows += len(valid)

        print(
            "MARKETQX HISTORY RECEIVED:",
            asset,
            "new_rows=",
            len(valid),
            "total=",
            total,
            flush=True
        )

    # =====================================================
    # EVENT STORE
    # =====================================================

    def _store(self, event, data):

        if self.verbose:

            print(
                "EVENT STORE:",
                repr(event),
                "type=",
                type(data).__name__,
                flush=True
            )

        # Instruments.
        if (
            event == "instruments/list"
            and isinstance(data, list)
        ):

            count = 0

            for row in data:

                if (
                    isinstance(row, (list, tuple))
                    and len(row) > 3
                ):

                    symbol = str(row[1])

                    self.instruments[symbol] = {
                        "id": row[0],
                        "symbol": symbol,
                        "name": row[2],
                        "type": row[3]
                    }

                    count += 1

                elif isinstance(row, dict):

                    symbol = (
                        row.get("symbol")
                        or row.get("name")
                        or row.get("asset")
                    )

                    if symbol:

                        self.instruments[str(symbol)] = row
                        count += 1

            if count:

                self.instruments_ready.set()

                print(
                    "MARKETQX INSTRUMENTS:",
                    count,
                    flush=True
                )

        # History.
        try:

            self._extract_history(event, data)

        except Exception as exc:

            self.history_errors += 1

            print(
                "HISTORY PARSE ERROR:",
                repr(exc),
                flush=True
            )

            traceback.print_exc()

        # Live tick rows.
        rows = []

        if isinstance(data, list):

            if data and isinstance(data[0], str):
                rows = [data]

            elif data and isinstance(data[0], (list, tuple)):
                rows = data

        accepted = 0

        for row in rows:

            decoded = decode_tick_row(row)

            if not decoded:
                continue

            asset, ts, price, direction = decoded

            self.last_price[asset] = price
            accepted += 1

            callback = self._tick_cb

            if callback:

                try:

                    callback(
                        asset,
                        ts,
                        price,
                        direction
                    )

                except TypeError:

                    try:
                        callback(asset, ts, price)

                    except Exception as exc:

                        print(
                            "TICK CALLBACK ERROR:",
                            repr(exc),
                            flush=True
                        )

                except Exception as exc:

                    print(
                        "TICK CALLBACK ERROR:",
                        repr(exc),
                        flush=True
                    )

        if self.verbose and accepted:

            print(
                "DECODED TICKS:",
                accepted,
                flush=True
            )

    # =====================================================
    # SUBSCRIPTIONS
    # =====================================================

    def follow(self, asset, period=60):

        asset = str(asset)

        print(
            "MARKETQX FOLLOW:",
            asset,
            "period=",
            period,
            flush=True
        )

        self.send(
            '42["instruments/follow",'
            + json.dumps(asset)
            + "]"
        )

        self.send(
            '42["instruments/update",'
            + json.dumps({
                "asset": asset,
                "period": int(period)
            })
            + "]"
        )

        self.send('42["tick"]')

    # =====================================================
    # HISTORY REQUEST
    # =====================================================

    def load_history(self, asset, period=60, offset=0):

        asset = str(asset)

        request = {
            "asset": asset,
            "index": 0,
            "offset": int(offset),
            "period": int(period),
            "time": int(time.time())
        }

        print(
            "HISTORY REQUEST SENT:",
            asset,
            "period=",
            period,
            "offset=",
            offset,
            flush=True
        )

        try:

            sent = self.send(
                '42["history/load",'
                + json.dumps(request)
                + "]"
            )

            if not sent:
                raise RuntimeError("WebSocket is not connected")

            self.history_requests += 1
            self._requested_assets.add(asset)

            self._last_history_request[asset] = time.time()

            print(
                "HISTORY LOAD EVENT SENT:",
                asset,
                flush=True
            )

            chart_request = {
                "asset": asset,
                "version": "1.0.0"
            }

            self.send(
                '42["chart_notification/get",'
                + json.dumps(chart_request)
                + "]"
            )

            print(
                "CHART NOTIFICATION REQUEST SENT:",
                asset,
                flush=True
            )

        except Exception as exc:

            self.history_errors += 1

            print(
                "HISTORY REQUEST ERROR:",
                asset,
                repr(exc),
                flush=True
            )

    # =====================================================

    def on_tick(self, callback):
        self._tick_cb = callback

    # -----------------------------------------------------

    def status(self):

        with self._history_lock:

            history_assets = len(self.history)

            history_rows = sum(
                len(rows)
                for rows in self.history.values()
            )

        return {
            "connected": self.connected,
            "instruments": len(self.instruments),
            "history_requests": self.history_requests,
            "history_responses": self.history_responses,
            "history_rows": history_rows,
            "history_assets": history_assets,
            "history_errors": self.history_errors,
            "requested_assets": len(self._requested_assets)
        }

    # -----------------------------------------------------

    def close(self):

        self._stop.set()
        self.connected = False

        try:

            if self._ws is not None:
                self._ws.close()

        except Exception:
            pass


# =========================================================
# STANDALONE TEST
# =========================================================

def main():

    import sys

    asset = (
        sys.argv[1]
        if len(sys.argv) > 1
        else "EURUSD_otc"
    )

    period = (
        int(sys.argv[2])
        if len(sys.argv) > 2
        else 60
    )

    qx = MarketQX(
        verbose=True
    ).connect(
        wait_instruments=75
    )

    print(
        "ASSETS AVAILABLE:",
        len(qx.instruments),
        flush=True
    )

    if qx.instruments and asset not in qx.instruments:

        otc = [
            name
            for name in qx.instruments
            if "otc" in name.lower()
        ]

        asset = (
            otc[0]
            if otc
            else next(iter(qx.instruments))
        )

    builder = CandleBuilder(period)

    qx.on_tick(
        lambda a, ts, price, direction=0:
        builder.add(ts, price)
        if a == asset else None
    )

    qx.follow(asset, period)
    qx.load_history(asset, period, 0)

    print(
        "STREAMING:",
        asset,
        "period:",
        period,
        flush=True
    )

    try:

        while True:

            time.sleep(5)

            print(
                "LIVE CANDLE:",
                builder.forming or "WAITING",
                "HISTORY:",
                len(qx.history.get(asset, [])),
                "STATUS:",
                qx.status(),
                flush=True
            )

    except KeyboardInterrupt:
        pass

    finally:
        qx.close()


if __name__ == "__main__":
    main()