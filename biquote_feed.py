"""BiQuote SignalR live Forex tick collector and real M1 candle builder.

Only normal Forex symbols are subscribed here. OTC symbols are never mixed
with BiQuote data. A candle is persisted only after the next minute begins.
"""
from __future__ import annotations

import asyncio
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any

from pysignalr.client import SignalRClient

log = logging.getLogger("BiQuote")
SYMBOLS = ["EURUSD", "AUDCHF", "GBPUSD", "USDJPY"]


class BiQuoteFeed:
    def __init__(self, store):
        self.store = store
        self.lock = threading.RLock()
        self.running = False
        self.thread = None
        self.state = {
            "connection": "NOT_STARTED", "last_error": "",
            "live_ticks": 0, "last_tick": None,
            "live_stream_available": True, "symbols": {},
        }
        self.forming: dict[str, dict[str, float]] = {}

    @staticmethod
    def _epoch(value: Any) -> float:
        if value is None:
            return time.time()
        if isinstance(value, (int, float)):
            n = float(value)
            return n / 1000 if n > 10_000_000_000 else n
        s = str(value).strip()
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return time.time()

    async def _extract(self, item: Any):
        if isinstance(item, list):
            for x in item:
                self._extract_one(x)
            return
        self._extract_one(item)

    def _extract_one(self, item: Any):
        if not isinstance(item, dict):
            return
        symbol = str(item.get("symbol", item.get("Symbol", ""))).upper()
        if symbol not in SYMBOLS:
            return
        price = item.get("mid", item.get("Mid", item.get("price", item.get("Price"))))
        if price is None:
            bid = item.get("bid", item.get("Bid"))
            ask = item.get("ask", item.get("Ask"))
            if bid is not None and ask is not None:
                price = (float(bid) + float(ask)) / 2
        try:
            price = float(price)
        except (TypeError, ValueError):
            return
        if not price > 0:
            return
        ts = self._epoch(item.get("timestamp", item.get("time", item.get("Timestamp"))))
        self.on_tick(symbol, ts, price)

    def on_tick(self, symbol: str, ts: float, price: float):
        minute = int(ts // 60) * 60
        key = "FOREX:" + symbol
        with self.lock:
            candle = self.forming.get(symbol)
            if candle is None:
                self.forming[symbol] = {"timestamp": minute, "open": price,
                    "high": price, "low": price, "close": price}
            elif minute == int(candle["timestamp"]):
                candle["high"] = max(candle["high"], price)
                candle["low"] = min(candle["low"], price)
                candle["close"] = price
            elif minute > int(candle["timestamp"]):
                # Save the prior minute only when a later real tick proves it closed.
                self.store.add_candle(symbol=key, timestamp=int(candle["timestamp"]),
                    open=candle["open"], high=candle["high"],
                    low=candle["low"], close=candle["close"], complete=True)
                self.forming[symbol] = {"timestamp": minute, "open": price,
                    "high": price, "low": price, "close": price}
            else:
                return  # out-of-order tick; never rewrite an earlier candle
            self.state["live_ticks"] += 1
            self.state["last_tick"] = {"symbol": symbol, "price": price,
                "timestamp": ts, "age_seconds": 0}
            self.state["symbols"][symbol] = {"price": price, "timestamp": ts,
                "candle": dict(self.forming[symbol])}
            self.state["connection"] = "CONNECTED"
            self.state["last_error"] = ""

    async def _run_session(self):
        client = SignalRClient("https://biquote.io/hubs/tick")
        client.on("ReceiveTick", self._extract)
        async def on_open():
            log.info("BiQuote connected; subscribing %s", SYMBOLS)
            await client.send("Subscribe", [SYMBOLS])
        client.on_open(on_open)
        await client.run()

    def _runner(self):
        backoff = 3
        while self.running:
            try:
                with self.lock:
                    self.state["connection"] = "CONNECTING"
                asyncio.run(self._run_session())
                if self.running:
                    raise ConnectionError("BiQuote stream ended")
            except Exception as exc:
                log.warning("BiQuote reconnect: %s", exc)
                with self.lock:
                    self.state["connection"] = "ERROR"
                    self.state["last_error"] = str(exc)
                time.sleep(backoff)
                backoff = min(30, backoff * 2)
            else:
                backoff = 3

    def start(self):
        if self.running:
            return
        self.running = True
        self.thread = threading.Thread(target=self._runner, daemon=True, name="BiQuote-Live")
        self.thread.start()

    def snapshot(self):
        with self.lock:
            state = dict(self.state)
            if state.get("last_tick"):
                state["last_tick"] = dict(state["last_tick"])
                state["last_tick"]["age_seconds"] = max(0, int(time.time() - state["last_tick"]["timestamp"]))
            state["symbols"] = {k: dict(v) for k, v in self.state["symbols"].items()}
            return state

    def stop(self):
        self.running = False
