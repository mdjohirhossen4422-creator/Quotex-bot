!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MarketQX Socket.IO feed decoder for Quotex OTC.

Supports legacy 4-field ticks:
    [asset, timestamp, price, direction]

And the newer 6-field binary tick rows:
    [asset, timestamp, instrument_id, price_integer, price_fraction, direction]

The candle database and dashboard consume ordinary numeric prices through
the existing on_tick(asset, timestamp, price, direction) callback.
This module only reads public market data; it does not place trades.
"""
from __future__ import annotations

import base64
import json
import os
import ssl
import sys
import threading
import time
import traceback
from collections import OrderedDict
from decimal import Decimal, InvalidOperation
from typing import Callable, Optional

import websocket


def _to_price(value) -> Optional[float]:
    """Convert a single numeric price without accepting NaN/inf/zero."""
    try:
        price = float(value)
        if price > 0 and price < float("inf") and price == price:
            return price
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _decode_tick_row(row):
    """Return (asset, timestamp, price, direction), or None.

    New feed examples resemble:
      [EURCHF_otc, 1796894206, 211, 0, 92412, 1]
    where 211 is the instrument id and 0 + 92412 is the price.
    """
    if not isinstance(row, (list, tuple)) or len(row) < 4:
        return None
    if not isinstance(row[0], str):
        return None

    asset = row[0]
    try:
        ts = float(row[1])
    except (TypeError, ValueError, OverflowError):
        return None

    price = None
    direction = 0

    if len(row) >= 6:
        # New binary format: asset, ts, instrument_id, whole, fraction, dir
        whole, fraction = row[3], row[4]
        try:
            whole_text = str(int(whole))
            fraction_text = str(int(fraction))
            if int(fraction) < 0:
                return None
            candidate = Decimal(whole_text + "." + fraction_text)
            price = _to_price(candidate)
            direction = row[5]
        except (TypeError, ValueError, InvalidOperation, OverflowError):
            return None
    elif len(row) == 5:
        # Intermediate format: asset, ts, whole, fraction, dir
        try:
            whole_text = str(int(row[2]))
            fraction_text = str(int(row[3]))
            if int(row[3]) < 0:
                return None
            candidate = Decimal(whole_text + "." + fraction_text)
            price = _to_price(candidate)
            direction = row[4]
        except (TypeError, ValueError, InvalidOperation, OverflowError):
            return None
    else:
        # Legacy format: asset, ts, price, dir
        price = _to_price(row[2])
        direction = row[3]

    if price is None or ts <= 0 or ts != ts:
        return None
    return asset, ts, price, direction


class CandleBuilder:
    """Aggregate live ticks into OHLC rows: [time, open, close, high, low]."""

    def __init__(self, period: int, on_closed: Optional[Callable[[list], None]] = None,
                 maxlen: int = 500):
        self.period = int(period)
        if self.period <= 0:
            raise ValueError("period must be positive")
        self.candles: "OrderedDict[int, list]" = OrderedDict()
        self.maxlen = maxlen
        self.on_closed = on_closed

    def add(self, ts: float, price: float) -> list:
        bucket = int(float(ts) // self.period) * self.period
        candle = self.candles.get(bucket)
        if candle is None:
            if self.candles and self.on_closed:
                for closed in self._drain_before(bucket):
                    try:
                        self.on_closed(closed)
                    except Exception:
                        traceback.print_exc()
            candle = [bucket, price, price, price, price]
            self.candles[bucket] = candle
            while len(self.candles) > self.maxlen:
                self.candles.popitem(last=False)
        else:
            candle[2] = price
            candle[3] = max(candle[3], price)
            candle[4] = min(candle[4], price)
        return candle

    def _drain_before(self, bucket: int) -> list[list]:
        closed = []
        for key in list(self.candles):
            if key < bucket:
                closed.append(self.candles.pop(key))
            else:
                break
        return closed

    @property
    def closed(self) -> list[list]:
        rows = list(self.candles.values())
        return rows[:-1] if rows else []

    @property
    def forming(self) -> Optional[list]:
        rows = list(self.candles.values())
        return rows[-1] if rows else None


class MarketQX:
    HOST = "ws2.market-qx.info"
    ORIGIN = "https://market-qx.info"

    def __init__(self, ssid: str = "", host: str = HOST, origin: str = ORIGIN,
                 verbose: bool = False, proxy: str = ""):
        self.ssid = ssid
        self.host = host
        self.origin = origin
        self.verbose = verbose
        self.proxy = proxy or os.environ.get("QX_PROXY", "")
        self.url = f"wss://{host}/socket.io/?EIO=3&transport=websocket"

        self.instruments: dict[str, dict] = {}
        self.history: dict[str, list] = {}
        self.last_price: dict[str, float] = {}
        self.instruments_ready = threading.Event()

        self._ws: Optional[websocket.WebSocket] = None
        self._stop = threading.Event()
        self._pending: Optional[str] = None
        self._tick_cb: Optional[Callable] = None
        self.connected = False
        self._send_lock = threading.Lock()

    def _headers(self) -> dict:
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
            "Sec-WebSocket-Key": base64.b64encode(os.urandom(16)).decode(),
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0 Safari/537.36"
            ),
        }

    def _proxy_opts(self) -> dict:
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

    def connect(self, wait_instruments: float = 75.0) -> "MarketQX":
        self._ws = websocket.create_connection(
            self.url,
            header=self._headers(),
            timeout=20,
            sslopt={"cert_reqs": ssl.CERT_REQUIRED},
            **self._proxy_opts(),
        )
        self._ws.settimeout(3)
        self._ws.recv()  # Engine.IO open packet
        self._ws.recv()  # Socket.IO connect acknowledgement
        self.connected = True
        threading.Thread(target=self._recv_loop, daemon=True).start()
        threading.Thread(target=self._keepalive, daemon=True).start()

        if self.ssid:
            payload = {
                "session": self.ssid,
                "isDemo": 1,
                "tournamentId": 0,
                "isFastHistory": True,
            }
            self.send("42[\"authorization\"," + json.dumps(payload) + "]")

        if wait_instruments:
            self.instruments_ready.wait(float(wait_instruments))
        return self

    def _keepalive(self):
        while not self._stop.is_set():
            try:
                self.send('42["tick"]')
            except Exception as exc:
                if not self._stop.is_set():
                    print("MARKETQX KEEPALIVE ERROR:", repr(exc), flush=True)
            self._stop.wait(5)

    def send(self, message: str):
        ws = self._ws
        if ws is None or self._stop.is_set():
            return
        with self._send_lock:
            ws.send(message)

    def _recv_loop(self):
        while not self._stop.is_set():
            try:
                self._dispatch(self._ws.recv())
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
            body = message[1:] if message[:1] == b"\x04" else message
            try:
                data = json.loads(body.decode("utf-8", "ignore"))
            except Exception:
                return
            event = self._pending
            self._pending = None
            self._store(event, data)
            return

        text = str(message).strip()
        if not (text.startswith("42") or text.startswith("45")):
            return
        try:
            payload = json.loads(text[text.find("["):])
        except Exception:
            return
        if not isinstance(payload, list) or not payload:
            return

        event = payload[0]
        self._pending = event
        if len(payload) >= 2:
            data = payload[1]
            if not (isinstance(data, dict) and data.get("_placeholder")):
                self._store(event, data)
                self._pending = None

    def _store(self, event, data):
        if event == "instruments/list" and isinstance(data, list):
            for row in data:
                if isinstance(row, (list, tuple)) and len(row) > 3:
                    symbol = str(row[1])
                    self.instruments[symbol] = {
                        "id": row[0],
                        "symbol": symbol,
                        "name": row[2],
                        "type": row[3],
                    }
            if self.instruments:
                self.instruments_ready.set()
                print("MARKETQX INSTRUMENTS:", len(self.instruments), flush=True)

        elif event in ("history/list/v2", "chart_notification/get") and isinstance(data, dict):
            asset = data.get("asset")
            candles = data.get("candles") or data.get("history")
            if asset and isinstance(candles, list):
                self.history[str(asset)] = candles

        # Live ticks arrive as a binary attachment or a direct event payload.
        rows = data if isinstance(data, list) else []
        if rows and isinstance(rows[0], (list, tuple)):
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
                        callback(asset, ts, price)
                    except Exception as exc:
                        print("MARKETQX TICK CALLBACK ERROR:", repr(exc), flush=True)
            if self.verbose and accepted:
                print("DECODED TICKS:", accepted, flush=True)

    def follow(self, asset: str, period: int = 60):
        self.send('42["instruments/follow",' + json.dumps(str(asset)) + "]")
        self.send('42["instruments/update",' + json.dumps({
            "asset": str(asset),
            "period": int(period),
        }) + "]")
        self.send('42["tick"]')

    def load_history(self, asset: str, period: int = 60, offset: int = 0):
        self.send('42["history/load",' + json.dumps({
            "asset": str(asset),
            "index": 0,
            "offset": int(offset),
            "period": int(period),
            "time": int(time.time()),
        }) + "]")
        self.send('42["chart_notification/get",' + json.dumps({
            "asset": str(asset),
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
    asset = sys.argv[1] if len(sys.argv) > 1 else "EURUSD_otc"
    period = int(sys.argv[2]) if len(sys.argv) > 2 else 60

    qx = MarketQX(verbose=True).connect(wait_instruments=75)
    print("ASSETS AVAILABLE:", len(qx.instruments), flush=True)
    if qx.instruments and asset not in qx.instruments:
        asset = next(iter(qx.instruments))
        print("Requested asset not found; using:", asset, flush=True)

    builder = CandleBuilder(period)
    qx.on_tick(lambda a, ts, price, direction=0:
               builder.add(ts, price) if a == asset else None)
    qx.follow(asset, period)
    print("STREAMING:", asset, "period:", period, flush=True)

    try:
        while True:
            time.sleep(5)
            candle = builder.forming
            if candle:
                print("LIVE CANDLE:", candle, flush=True)
            else:
                print("WAITING FOR TICKS...", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        qx.close()


if __name__ == "__main__":
    main()