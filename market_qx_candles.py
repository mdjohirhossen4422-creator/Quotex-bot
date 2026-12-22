#!/usr/bin/env python3
# market_qx_candles.py

import json
import os
import ssl
import time
import threading
import traceback
from collections import OrderedDict

import websocket


class CandleBuilder:
    def __init__(self, period=60, maxlen=500):
        self.period = period
        self.candles = OrderedDict()
        self.maxlen = maxlen

    def add(self, ts, price):
        bucket = int(ts // self.period) * self.period
        candle = self.candles.get(bucket)

        if candle is None:
            candle = [bucket, price, price, price, price]
            self.candles[bucket] = candle
        else:
            candle[2] = price
            candle[3] = max(candle[3], price)
            candle[4] = min(candle[4], price)

        while len(self.candles) > self.maxlen:
            self.candles.popitem(last=False)

        return candle

    @property
    def closed(self):
        rows = list(self.candles.values())
        return rows[:-1] if rows else []


class MarketQX:
    HOST = "ws2.market-qx.info"
    ORIGIN = "https://market-qx.info"

    def __init__(self):
        self.url = (
            f"wss://{self.HOST}/socket.io/"
            "?EIO=3&transport=websocket"
        )
        self.ws = None
        self.stop_event = threading.Event()
        self.connected = False
        self.instruments = {}
        self.last_price = {}
        self.builders = {}
        self.tick_count = 0
        self.last_tick = 0
        self.lock = threading.RLock()

    def connect(self):
        self.ws = websocket.create_connection(
            self.url,
            timeout=20,
            origin=self.ORIGIN,
            sslopt={"cert_reqs": ssl.CERT_REQUIRED}
        )
        self.ws.settimeout(3)

        first = self.ws.recv()
        if not str(first).startswith("0"):
            raise RuntimeError("Invalid Engine.IO handshake")

        self.ws.send("40")
        self.connected = True

        threading.Thread(
            target=self._receive_loop,
            daemon=True
        ).start()

        threading.Thread(
            target=self._heartbeat,
            daemon=True
        ).start()

        return self

    def send(self, message):
        with self.lock:
            if self.ws and self.connected:
                self.ws.send(message)

    def _heartbeat(self):
        while not self.stop_event.wait(5):
            try:
                self.send('42["tick"]')
            except Exception:
                self.connected = False
                break

    def _receive_loop(self):
        while not self.stop_event.is_set():
            try:
                msg = self.ws.recv()
                self._dispatch(msg)

            except websocket.WebSocketTimeoutException:
                continue

            except Exception as exc:
                print("FEED RECEIVE ERROR:", exc, flush=True)
                self.connected = False
                break

    def _dispatch(self, msg):
        if isinstance(msg, bytes):
            try:
                data = json.loads(msg.decode("utf-8"))
                self._process_ticks(data)
            except Exception:
                pass
            return

        msg = str(msg)

        if msg == "2":
            self.send("3")
            return

        if msg.startswith("42"):
            try:
                arr = json.loads(msg[2:])
                event = arr[0]
                data = arr[1] if len(arr) > 1 else None

                if event == "instruments/list":
                    self._load_instruments(data)

                elif isinstance(data, list):
                    self._process_ticks(data)

            except Exception as exc:
                print("DECODE ERROR:", exc, flush=True)

    def _load_instruments(self, rows):
        if not isinstance(rows, list):
            return

        for row in rows:
            if isinstance(row, list) and len(row) >= 4:
                symbol = str(row[1])
                self.instruments[symbol] = {
                    "id": row[0],
                    "symbol": symbol,
                    "name": row[2],
                    "type": row[3]
                }

        print(
            "MARKET PAIRS RECEIVED:",
            len(self.instruments),
            flush=True
        )

    def _process_ticks(self, data):
        if not isinstance(data, list):
            return

        for row in data:
            if not isinstance(row, list) or len(row) < 3:
                continue

            symbol = str(row[0])

            try:
                ts = float(row[1])
                price = float(row[2])
            except (ValueError, TypeError):
                continue

            if price <= 0:
                continue

            self.last_price[symbol] = price
            self.last_tick = time.time()
            self.tick_count += 1

            builder = self.builders.get(symbol)
            if builder:
                builder.add(ts, price)

    def follow(self, symbol):
        if symbol not in self.instruments:
            print("PAIR NOT FOUND:", symbol, flush=True)
            return False

        self.builders.setdefault(symbol, CandleBuilder(60))

        self.send(
            '42["instruments/follow",'
            + json.dumps(symbol)
            + ']'
        )

        self.send(
            '42["instruments/update",'
            + json.dumps({
                "asset": symbol,
                "period": 60
            })
            + ']'
        )

        self.send('42["tick"]')

        print("SUBSCRIBED:", symbol, flush=True)
        return True

    def status(self):
        return {
            "connection": (
                "CONNECTED" if self.connected else "DISCONNECTED"
            ),
            "pair_count": len(self.instruments),
            "ticks": self.tick_count,
            "last_tick": self.last_tick,
            "live_pairs": list(self.last_price.keys()),
        }

    def close(self):
        self.stop_event.set()
        self.connected = False
        try:
            self.ws.close()
        except Exception:
            pass


if __name__ == "__main__":
    qx = MarketQX()

    try:
        qx.connect()
        print("WAITING FOR MARKET PAIRS...", flush=True)

        for _ in range(75):
            if qx.instruments:
                break
            time.sleep(1)

        print("AVAILABLE PAIRS:", list(qx.instruments), flush=True)

        wanted = ["AUDCHF", "AUDCHF_otc", "USDBDT_otc"]

        for pair in wanted:
            qx.follow(pair)

        while True:
            time.sleep(10)
            print("FEED STATUS:", qx.status(), flush=True)

    except Exception:
        traceback.print_exc()

    finally:
        qx.close()