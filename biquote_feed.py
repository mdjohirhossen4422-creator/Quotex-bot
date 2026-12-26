import asyncio
import json
import logging
import threading
import time
from datetime import datetime, timezone

from pysignalr.client import SignalRClient

log = logging.getLogger("BiQuote")

HUB_URL = "https://biquote.io/hubs/tick"

SYMBOLS = ["EURUSD", "AUDCHF", "GBPUSD", "USDJPY"]


class BiQuoteFeed:
    def __init__(self, store):
        self.store = store
        self.lock = threading.RLock()
        self.running = False
        self.thread = None

        self.status = "NOT_STARTED"
        self.error = ""
        self.last_tick = None
        self.tick_count = 0
        self.latest = {}

        # Current unfinished M1 candles, one per Forex symbol.
        self.current = {}

    def state(self):
        with self.lock:
            return {
                "status": self.status,
                "error": self.error,
                "last_tick": self.last_tick,
                "tick_count": self.tick_count,
                "latest": dict(self.latest),
                "symbols": list(SYMBOLS)
            }

    @staticmethod
    def _timestamp(value):
        if value is None:
            return int(time.time())

        try:
            number = float(value)
            if number > 10_000_000_000:
                number /= 1000
            if number > 0:
                return int(number)
        except (TypeError, ValueError):
            pass

        try:
            parsed = datetime.fromisoformat(
                str(value).replace("Z", "+00:00")
            )
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return int(parsed.timestamp())
        except Exception:
            return int(time.time())

    def _find_tick(self, value):
        """Find a symbol/price pair in common SignalR payload shapes."""
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except Exception:
                return

        if isinstance(value, dict):
            symbol = None
            for key in ("symbol", "asset", "instrument", "pair", "name"):
                if key in value:
                    symbol = str(value[key]).upper().replace("/", "")
                    break

            price = None
            for key in ("price", "rate", "last", "close", "value"):
                if key in value:
                    try:
                        price = float(value[key])
                        break
                    except (TypeError, ValueError):
                        pass

            if price is None and "bid" in value and "ask" in value:
                try:
                    price = (
                        float(value["bid"]) + float(value["ask"])
                    ) / 2
                except (TypeError, ValueError):
                    pass

            if symbol in SYMBOLS and price and price > 0:
                stamp = value.get(
                    "timestamp",
                    value.get("time", value.get("ts"))
                )
                return symbol, price, self._timestamp(stamp)

            for child in value.values():
                found = self._find_tick(child)
                if found:
                    return found

        elif isinstance(value, (list, tuple)):
            for child in value:
                found = self._find_tick(child)
                if found:
                    return found

        return None

    def on_tick(self, *args):
        try:
            found = self._find_tick(args)

            if not found:
                return

            symbol, price, stamp = found
            minute = (stamp // 60) * 60

            with self.lock:
                candle = self.current.get(symbol)

                if candle is None:
                    self.current[symbol] = {
                        "timestamp": minute,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price
                    }

                elif minute == candle["timestamp"]:
                    candle["high"] = max(candle["high"], price)
                    candle["low"] = min(candle["low"], price)
                    candle["close"] = price

                elif minute > candle["timestamp"]:
                    # Save only the completed previous minute.
                    self.store.add_candle(
                        symbol=symbol,
                        timestamp=candle["timestamp"],
                        open=candle["open"],
                        high=candle["high"],
                        low=candle["low"],
                        close=candle["close"],
                        complete=True
                    )

                    self.current[symbol] = {
                        "timestamp": minute,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price
                    }

                else:
                    # Ignore out-of-order old ticks.
                    return

                self.last_tick = int(time.time())
                self.tick_count += 1
                self.latest[symbol] = {
                    "price": price,
                    "time": stamp
                }
                self.status = "CONNECTED"
                self.error = ""

        except Exception as exc:
            log.exception("BiQuote tick handler error")
            with self.lock:
                self.error = str(exc)

    async def _connect(self):
        client = SignalRClient(HUB_URL)

        client.on("ReceiveTick", self.on_tick)

        def connected():
            with self.lock:
                self.status = "CONNECTED"
                self.error = ""

            log.info("BiQuote connected; subscribing to Forex symbols")
            client.send("Subscribe", [SYMBOLS])

        client.on_open(connected)

        with self.lock:
            self.status = "CONNECTING"

        await client.run()

    def _worker(self):
        while self.running:
            try:
                asyncio.run(self._connect())

                if self.running:
                    raise RuntimeError("BiQuote connection closed")

            except Exception as exc:
                log.exception("BiQuote connection error")
                with self.lock:
                    self.status = "RECONNECTING"
                    self.error = str(exc)

            for _ in range(5):
                if not self.running:
                    break
                time.sleep(1)

    def start(self):
        if self.running:
            return

        self.running = True
        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="BiQuote-Live-Feed"
        )
        self.thread.start()

    def stop(self):
        self.running = False
