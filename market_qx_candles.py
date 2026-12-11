#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MarketQX Socket.IO feed decoder for Quotex OTC.
Reads public quote data only. It never logs in to a broker or places trades.

Observed live binary tick format:
    b'\\x04[["XAUUSD_otc", 1796976513.457, 3764.299, 0]]'

Decoded callback:
    on_tick(asset, timestamp, price, direction)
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


def _finite_positive(value) -> Optional[float]:
    try:
        number = float(value)
        if number > 0 and number < float("inf") and number == number:
            return number
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _decode_tick_row(row):
    """Decode supported MarketQX tick rows into (asset, ts, price, direction)."""
    if not isinstance(row, (list, tuple)) or len(row) < 4:
        return None
    if not isinstance(row[0], str) or not row[0].strip():
        return None

    asset = row[0].strip()
    try:
        ts = float(row[1])
    except (TypeError, ValueError, OverflowError):
        return None

    direction = 0
    price = None

    # Observed format from the user's Render logs:
    # [symbol, unix_timestamp_seconds, numeric_price, direction]
    if len(row) == 4:
        price = _finite_positive(row[2])
        direction = row[3]

    # Some feed versions split a price into whole and fractional parts.
    elif len(row) == 5:
        try:
            whole = int(row[2])
            fraction = int(row[3])
            if fraction < 0:
                return None
            price = _finite_positive(Decimal(f"{whole}.{fraction}"))
            direction = row[4]
        except (TypeError, ValueError, InvalidOperation, OverflowError):
            return None

    # Other versions include an instrument id before the split price.
    elif len(row) >= 6:
        try:
            whole = int(row[3])
            fraction = int(row[4])
            if fraction < 0:
                return None
            price = _finite_positive(Decimal(f"{whole}.{fraction}"))
            direction = row[5]
        except (TypeError, ValueError, InvalidOperation, OverflowError):
            # Fall back to the common [symbol, ts, price, direction, ...] layout.
            price = _finite_positive(row[2])
            direction = row[3]

    if price is None or ts <= 0 or ts != ts:
        return None

    # Normalize millisecond timestamps if a server ever sends them.
    if ts > 100_000_000_000:
        ts /= 1000.0

    return asset, ts, price, direction


class CandleBuilder:
    """Build OHLC candles; each row is [bucket, open, close, high, low]."""

    def __init__(self, period: int, on_closed: Optional[Callable] = None,
                 maxlen: int = 500):
        self.period = int(period)
        if self.period <= 0:
            raise ValueError("period must be positive")
        self.candles = OrderedDict()
        self.maxlen = int(maxlen)
        self.on_closed = on_closed
        self.lock = threading.RLock()

    def add(self, ts: float, price: float):
        ts = float(ts)
        price = _finite_positive(price)
        if price is None or ts <= 0:
            return None

        bucket = int(ts // self.period) * self.period
        with self.lock:
            current = self.candles.get(bucket)

            if current is None:
                closed_rows = []
                for old_bucket in list(self.candles.keys()):
                    if old_bucket < bucket:
                        closed_rows.append(self.candles.pop(old_bucket))
                    else:
                        break

                for row in closed_rows:
                    if self.on_closed:
                        try:
                            self.on_closed(row)
                        except Exception:
                            traceback.print_exc()

                current = [bucket, price, price, price, price]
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
            return [list(row) for row in rows[:-1]]

    @property
    def forming(self):
        with self.lock:
            rows = list(self.candles.values())
            return list(rows[-1]) if rows else None


class MarketQX:
    HOST = "ws2.market-qx.info"
    ORIGIN = "https://market-qx.info"

    def __init__(self, ssid: str = "", host: str = HOST,
                 origin: str = ORIGIN, verbose: bool = False,
                 proxy: str = ""):
        self.ssid = ssid
        self.host = host
        self.origin = origin
        self.verbose = bool(verbose)
        self.proxy = proxy or os.environ.get("QX_PROXY", "")
        self.url = f"wss://{self.host}/socket.io/?EIO=3&transport=websocket"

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
        self._recv_thread = None
        self._ping_thread = None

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
            "Sec-WebSocket-Key": base64.b64encode(os.urandom(16)).decode("ascii"),
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0 Safari/537.36"
            ),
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
        options = {"http_proxy_host": host, "http_proxy_port": int(port)}
        if scheme.startswith("socks"):
            options["proxy_type"] = scheme
        if auth:
            options["http_proxy_auth"] = auth
        return options

    def connect(self, wait_instruments: float = 75.0):
        self._stop.clear()
        self._ws = websocket.create_connection(
            self.url,
            header=self._headers(),
            timeout=20,
            sslopt={"cert_reqs": ssl.CERT_REQUIRED},
            **self._proxy_options(),
        )
        # Engine.IO open packet and Socket.IO namespace acknowledgement.
        self._ws.settimeout(3)
        first = self._ws.recv()
        second = self._ws.recv()
        if self.verbose:
            print("MARKETQX HANDSHAKE:", repr(first)[:180], repr(second)[:180], flush=True)

        self.connected = True
        self._recv_thread = threading.Thread(
            target=self._recv_loop, daemon=True, name="marketqx-receiver"
        )
        self._recv_thread.start()
        self._ping_thread = threading.Thread(
            target=self._keepalive, daemon=True, name="marketqx-keepalive"
        )
        self._ping_thread.start()

        if self.ssid:
            auth = {
                "session": self.ssid,
                "isDemo": 1,
                "tournamentId": 0,
                "isFastHistory": True,
            }
            self.send('42["authorization",' + json.dumps(auth) + "]")

        if wait_instruments:
            self.instruments_ready.wait(float(wait_instruments))
        return self

    def send(self, message: str):
        ws = self._ws
        if ws is None or self._stop.is_set():
            return
        with self._send_lock:
            ws.send(message)

    def _keepalive(self):
        while not self._stop.wait(5):
            try:
                self.send('42["tick"]')
            except Exception as exc:
                if not self._stop.is_set():
                    print("MARKETQX KEEPALIVE ERROR:", repr(exc), flush=True)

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
                    print("MARKETQX RECEIVE ERROR:", repr(exc), flush=True)
                time.sleep(0.5)

    def _dispatch(self, message):
        if self.verbose:
            print("RAW:", repr(message)[:240], flush=True)

        if isinstance(message, bytes):
            # Socket.IO binary attachment frames commonly carry a leading 0x04.
            body = message[1:] if message[:1] == b"\x04" else message
            try:
                data = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                if self.verbose:
                    print("BINARY JSON DECODE FAILED", flush=True)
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
        if not (text.startswith("42") or text.startswith("45")):
            return

        try:
            payload = json.loads(text[text.find("["):])
        except (ValueError, TypeError):
            return
        if not isinstance(payload, list) or not payload:
            return

        event = payload[0]
        self._pending = event
        if len(payload) < 2:
            return

        data = payload[1]
        if isinstance(data, dict) and data.get("_placeholder"):
            # The following WebSocket binary frame contains the event data.
            return

        self._pending = None
        self._store(event, data)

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
                        "type": row[3],
                    }
                    count += 1
            if count:
                self.instruments_ready.set()
                print("MARKETQX INSTRUMENTS:", count, flush=True)

        if event in ("history/list/v2", "chart_notification/get") and isinstance(data, dict):
            asset = data.get("asset")
            candles = data.get("candles") or data.get("history")
            if asset and isinstance(candles, list):
                self.history[str(asset)] = candles

        # Tick payloads may be a list of rows or a single row.
        rows = []
        if isinstance(data, list):
            if data and isinstance(data[0], str):
                rows = [data]
            elif data and isinstance(data[0], (list, tuple)):
                rows = data

        accepted = 0
        for row in rows:
            decoded = _decode_tick_row(row)
            if not decoded:
                continue
            asset, ts, price, direction = decoded
            self.last_price[asset] = price
            accepted += 1
            callback = self._tick_cb
            if callback:
                try:
                    callback(asset, ts, price, direction)
                except TypeError:
                    try:
                        callback(asset, ts, price)
                    except Exception as exc:
                        print("MARKETQX TICK CALLBACK ERROR:", repr(exc), flush=True)
                except Exception as exc:
                    print("MARKETQX TICK CALLBACK ERROR:", repr(exc), flush=True)

        if self.verbose and accepted:
            print("DECODED TICKS:", accepted, flush=True)

    def follow(self, asset: str, period: int = 60):
        asset = str(asset)
        self.send('42["instruments/follow",' + json.dumps(asset) + "]")
        self.send('42["instruments/update",' + json.dumps({
            "asset": asset,
            "period": int(period),
        }) + "]")
        self.send('42["tick"]')

    def load_history(self, asset: str, period: int = 60, offset: int = 0):
        asset = str(asset)
        self.send('42["history/load",' + json.dumps({
            "asset": asset,
            "index": 0,
            "offset": int(offset),
            "period": int(period),
            "time": int(time.time()),
        }) + "]")
        self.send('42["chart_notification/get",' + json.dumps({
            "asset": asset,
            "version": "1.0.0",
        }) + "]")

    def on_tick(self, callback: Callable):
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

    asset = sys.argv[1] if len(sys.argv) > 1 else "EURUSD_otc"
    period = int(sys.argv[2]) if len(sys.argv) > 2 else 60

    qx = MarketQX(verbose=True).connect(wait_instruments=75)
    print("ASSETS AVAILABLE:", len(qx.instruments), flush=True)
    if qx.instruments and asset not in qx.instruments:
        otc = [name for name in qx.instruments if "otc" in name.lower()]
        asset = otc[0] if otc else next(iter(qx.instruments))
        print("Requested asset not found; using:", asset, flush=True)

    builder = CandleBuilder(period)
    qx.on_tick(lambda a, ts, price, direction=0:
               builder.add(ts, price) if a == asset else None)
    qx.follow(asset, period)
    print("STREAMING:", asset, "period:", period, flush=True)

    try:
        while True:
            time.sleep(5)
            print("LIVE CANDLE:", builder.forming or "WAITING FOR TICKS", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        qx.close()


if __name__ == "__main__":
    main()