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
        self.current = {}

    def state(self):
        with self.lock:
            now = int(time.time())

            age = (
                now - self.last_tick
                if self.last_tick else None
            )

            return {
                "status": self.status,
                "error": self.error,
                "last_tick": self.last_tick,
                "tick_age": age,
                "tick_count": self.tick_count,
                "latest": dict(self.latest),
                "symbols": list(SYMBOLS),
                "live": bool(age is not None and age <= 30)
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
                parsed = parsed.replace(
                    tzinfo=timezone.utc
                )

            return int(parsed.timestamp())

        except Exception:
            return int(time.time())

    def _find_tick(self, value):
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except Exception:
                return None

        if isinstance(value, dict):

            symbol = None

            for key in (
                "symbol",
                "asset",
                "instrument",
                "pair",
                "name"
            ):
                if key in value:
                    symbol = (
                        str(value[key])
                        .upper()
                        .replace("/", "")
                    )
                    break

            price = None

            for key in (
                "mid",
                "price",
                "rate",
                "last",
                "close",
                "value"
            ):
                if key in value:
                    try:
                        price = float(value[key])
                        break
                    except (TypeError, ValueError):
                        pass

            if price is None:
                try:
                    bid = float(value["bid"])
                    ask = float(value["ask"])
                    price = (bid + ask) / 2
                except (KeyError, TypeError, ValueError):
                    pass

            if (
                symbol in SYMBOLS
                and price is not None
                and price > 0
            ):
                stamp = value.get(
                    "timestamp",
                    value.get("time", value.get("ts"))
                )

                return (
                    symbol,
                    price,
                    self._timestamp(stamp)
                )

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

    async def on_tick(self, *args):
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
                    candle["high"] = max(
                        candle["high"], price
                    )
                    candle["low"] = min(
                        candle["low"], price
                    )
                    candle["close"] = price

                elif minute > candle["timestamp"]:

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
            log.exception("BiQuote tick handler failed")

            with self.lock:
                self.error = str(exc)

    async def _connect(self):
        client = SignalRClient(
            HUB_URL,
            connection_timeout=20,
            ping_interval=10,
            retry_count=2
        )

        async def connected():
            log.info("BiQuote SignalR connected")

            with self.lock:
                self.status = "SUBSCRIBING"
                self.error = ""

            # SignalR method arguments:
            # Subscribe(string[] symbols)
            client.send("Subscribe", [SYMBOLS])

            log.info(
                "BiQuote subscription sent: %s",
                SYMBOLS
            )

        async def disconnected():
            log.warning("BiQuote SignalR disconnected")

            with self.lock:
                self.status = "DISCONNECTED"

        async def connection_error(exc):
            message = getattr(exc, "error", str(exc))

            log.error(
                "BiQuote SignalR server error: %s",
                message
            )

            with self.lock:
                self.error = str(message)

        client.on("ReceiveTick", self.on_tick)
        client.on_open(connected)
        client.on_close(disconnected)
        client.on_error(connection_error)

        with self.lock:
            self.status = "CONNECTING"
            self.error = ""

        log.info("Connecting to BiQuote: %s", HUB_URL)

        await client.run()

    def _worker(self):
        delay = 10

        while self.running:
            try:
                asyncio.run(self._connect())

                if self.running:
                    raise RuntimeError(
                        "BiQuote connection closed unexpectedly"
                    )

            except Exception as exc:
                log.exception(
                    "BiQuote connection failed"
                )

                with self.lock:
                    self.status = "RECONNECTING"
                    self.error = str(exc)

            if not self.running:
                break

            log.warning(
                "BiQuote reconnecting in %s seconds",
                delay
            )

            time.sleep(delay)

            delay = min(delay * 2, 120)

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

        log.info("BiQuote feed worker started")

    def stop(self):
        self.running = False

        with self.lock:
            self.status = "STOPPED"

        log.info("BiQuote feed stopped")
