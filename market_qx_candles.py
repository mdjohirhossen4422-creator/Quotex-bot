#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX MARKETQX FEED ENGINE
M1 OTC live ticks + historical candle receiver.
Signal-only. No broker login or auto trading.
"""

from __future__ import annotations

import base64
import json
import os
import ssl
import threading
import time
import traceback

from collections import OrderedDict
from decimal import Decimal, InvalidOperation
from typing import Callable, Optional

import websocket


def finite_positive(value):
    try:
        n = float(value)
        if n > 0 and n < float("inf") and n == n:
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
    if not isinstance(row, (list, tuple)) or len(row) < 4:
        return None

    if not isinstance(row[0], str):
        return None

    asset = row[0].strip()
    ts = normalize_timestamp(row[1])

    if not asset or ts is None:
        return None

    direction = 0
    price = None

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
        except (TypeError, ValueError, InvalidOperation):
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
        except (TypeError, ValueError, InvalidOperation):
            price = finite_positive(row[2])
            direction = row[3]

    if price is None:
        return None

    return asset, ts, price, direction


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


class MarketQX:

    HOST = "ws2.market-qx.info"
    ORIGIN = "https://market-qx.info"

    HISTORY_EVENTS = {
        "history/list/v2",
        "chart_notification/get",
        "history/list",
        "history",
        "chart_notification"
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

    def connect(self, wait_instruments=75.0):

        self._stop.clear()

        self._ws = websocket.create_connection(
            self.url,
            header=self._headers(),
            timeout=20,
            sslopt={"cert_reqs": ssl.CERT_REQUIRED},
            **self._proxy_options()
        )

        self._ws.settimeout(3)

        first = self._ws.recv()
        second = self._ws.recv()

        if self.verbose:
            print(
                "MARKETQX HANDSHAKE:",
                repr(first)[:180],
                repr(second)[:180],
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

        if wait_instruments:
            self.instruments_ready.wait(
                float(wait_instruments)
            )

        return self

    def send(self, message):

        if self._ws is None or self._stop.is_set():
            return

        with self._send_lock:
            self._ws.send(message)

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

    def _dispatch(self, message):

        if self.verbose:
            print(
                "RAW:",
                repr(message)[:300],
                flush=True
            )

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

            except (UnicodeDecodeError, json.JSONDecodeError):
                if self.verbose:
                    print(
                        "BINARY JSON DECODE FAILED",
                        flush=True
                    )
                return

            event = self._pending
            self._pending = None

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
            return

        if not isinstance(payload, list) or not payload:
            return

        event = payload[0]

        self._pending = event

        if len(payload) < 2:
            return

        data = payload[1]

        if (
            isinstance(data, dict)
            and data.get("_placeholder")
        ):
            return

        self._pending = None

        self._store(event, data)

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

    def _looks_like_candle(self, row):

        if isinstance(row, dict):

            keys = {
                "open", "close", "high", "low"
            }

            return (
                keys.issubset(row.keys())
                and any(
                    k in row
                    for k in ("time", "timestamp", "ts")
                )
            )

        if isinstance(row, (list, tuple)) and len(row) >= 5:

            try:
                values = [float(x) for x in row[:5]]

                ts = values[0]

                return (
                    ts > 1000000000
                    and min(values[1:]) > 0
                )

            except (TypeError, ValueError, OverflowError):
                return False

        return False

    def _extract_history(self, event, data):

        if event not in self.HISTORY_EVENTS:
            return

        asset = None
        rows = None

        if isinstance(data, dict):

            asset = (
                data.get("asset")
                or data.get("symbol")
                or data.get("active")
                or data.get("instrument")
            )

            rows = (
                data.get("candles")
                or data.get("history")
                or data.get("data")
                or data.get("result")
            )

            if isinstance(rows, dict):
                rows = (
                    rows.get("candles")
                    or rows.get("history")
                    or rows.get("data")
                )

        elif isinstance(data, (list, tuple)):

            # Some responses may contain:
            # [asset, candle_rows]
            if (
                len(data) >= 2
                and isinstance(data[0], (str, int))
                and isinstance(data[1], list)
            ):
                asset = data[0]
                rows = data[1]

            # Or a direct candle-row list.
            elif data and all(
                self._looks_like_candle(x)
                for x in data
            ):
                rows = data

        if not isinstance(rows, list):
            if self.verbose:
                print(
                    "HISTORY FORMAT NOT RECOGNIZED:",
                    event,
                    repr(data)[:500],
                    flush=True
                )
            return

        if not asset:

            if self.verbose:
                print(
                    "HISTORY RESPONSE WITHOUT ASSET:",
                    event,
                    "rows=",
                    len(rows),
                    flush=True
                )

            return

        asset = self._resolve_asset(asset)

        if not asset:
            return

        valid = [
            row for row in rows
            if self._looks_like_candle(row)
        ]

        if not valid:
            if self.verbose:
                print(
                    "HISTORY HAS NO VALID CANDLES:",
                    asset,
                    repr(rows[:2]),
                    flush=True
                )
            return

        with self._history_lock:

            old = self.history.get(asset, [])

            combined = {}

            for row in old + valid:

                if isinstance(row, dict):
                    ts = (
                        row.get("timestamp")
                        or row.get("time")
                        or row.get("ts")
                    )
                else:
                    ts = row[0]

                try:
                    ts = int(float(ts))
                    if ts > 10000000000:
                        ts //= 1000
                    combined[ts] = row
                except (TypeError, ValueError, OverflowError):
                    continue

            self.history[asset] = [
                combined[k]
                for k in sorted(combined)
            ][-1000:]

            self.history_responses += 1
            self.history_rows += len(valid)

        print(
            "MARKETQX HISTORY RECEIVED:",
            asset,
            "rows=",
            len(valid),
            "total=",
            len(self.history[asset]),
            flush=True
        )

    def _store(self, event, data):

        if event == "instruments/list" and isinstance(data, list):

            count = 0

            for row in data:

                if isinstance(row, (list, tuple)) and len(row) > 3:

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

        # Process history independently from tick messages.
        try:
            self._extract_history(event, data)
        except Exception as exc:
            self.history_errors += 1

            print(
                "HISTORY PARSE ERROR:",
                repr(exc),
                flush=True
            )

        # Live tick decoding.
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

    def follow(self, asset, period=60):

        asset = str(asset)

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

    def load_history(self, asset, period=60, offset=0):

        asset = str(asset)

        request = {
            "asset": asset,
            "index": 0,
            "offset": int(offset),
            "period": int(period),
            "time": int(time.time())
        }

        self.send(
            '42["history/load",'
            + json.dumps(request)
            + "]"
        )

        self.send(
            '42["chart_notification/get",'
            + json.dumps({
                "asset": asset,
                "version": "1.0.0"
            })
            + "]"
        )

    def on_tick(self, callback):
        self._tick_cb = callback

    def close(self):

        self._stop.set()
        self.connected = False

        try:
            if self._ws is not None:
                self._ws.close()
        except Exception:
            pass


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

    qx = MarketQX(verbose=True).connect(
        wait_instruments=75
    )

    print(
        "ASSETS AVAILABLE:",
        len(qx.instruments),
        flush=True
    )

    if qx.instruments and asset not in qx.instruments:

        otc = [
            name for name in qx.instruments
            if "otc" in name.lower()
        ]

        asset = otc[0] if otc else next(
            iter(qx.instruments)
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
                flush=True
            )

    except KeyboardInterrupt:
        pass

    finally:
        qx.close()


if __name__ == "__main__":
    main()