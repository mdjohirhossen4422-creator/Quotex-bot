import os
import time
import json
import logging
import threading
import urllib.request
import urllib.parse

from candle_store import CandleStore

log = logging.getLogger("MultiFeed")

BASE_URL = "https://otcfeed.com/v1/candles"

PUBLIC_SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

ALL_SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

# 3 symbols x approximately 16 rounds = 48 requests/day
POLL_SECONDS = max(
    5400,
    int(os.getenv("OTCFEED_POLL_SECONDS", "5400"))
)

MAX_AGE = 180


class MultiFeed:

    def __init__(self, assets=None, periods=None, store=None):
        self.assets = list(assets or ALL_SYMBOLS)
        self.store = store or CandleStore()

        self.running = False
        self.thread = None
        self.lock = threading.RLock()

        self.status = "WAIT"
        self.last_error = None
        self.last_update = None
        self.last_request = None
        self.last_saved = 0

        self.symbol_results = {
            s: {
                "status": "WAIT",
                "received": 0,
                "saved": 0,
                "candles": [],
                "last_price": None,
                "reason": "Waiting for public feed"
            }
            for s in self.assets
        }

    def fetch(self, symbol):
        if symbol not in PUBLIC_SYMBOLS:
            raise RuntimeError(
                "No keyless public data for " + symbol
            )

        params = urllib.parse.urlencode({
            "symbol": symbol,
            "tf": "1m",
            "limit": 100
        })

        req = urllib.request.Request(
            BASE_URL + "?" + params,
            headers={
                "User-Agent": "QX-QUANT/1.0",
                "Accept": "application/json"
            }
        )

        with urllib.request.urlopen(req, timeout=20) as response:
            data = json.loads(
                response.read().decode("utf-8")
            )

        if not isinstance(data, dict) or not data.get("ok"):
            raise RuntimeError("Feed returned no valid data")

        if data.get("symbol") != symbol:
            raise RuntimeError("Symbol mismatch")

        result = []

        for c in data.get("candles", []):
            try:
                timestamp = int(c["time"])

                if timestamp > 10_000_000_000:
                    timestamp //= 1000

                item = {
                    "time": timestamp,
                    "open": float(c["open"]),
                    "high": float(c["high"]),
                    "low": float(c["low"]),
                    "close": float(c["close"]),
                    "complete": bool(c.get("complete", False))
                }

                values = [
                    item["open"], item["high"],
                    item["low"], item["close"]
                ]

                if timestamp <= 0 or min(values) <= 0:
                    continue

                if not all(
                    __import__("math").isfinite(v)
                    for v in values
                ):
                    continue

                if item["high"] < max(
                    item["open"], item["low"], item["close"]
                ):
                    continue

                if item["low"] > min(
                    item["open"], item["high"], item["close"]
                ):
                    continue

                result.append(item)

            except (KeyError, TypeError, ValueError):
                continue

        result.sort(key=lambda x: x["time"])

        # Remove duplicate timestamps
        unique = {c["time"]: c for c in result}
        result = [unique[t] for t in sorted(unique)]

        if not result:
            raise RuntimeError("No valid candles")

        return result

    def scan_once(self):
        total_saved = 0
        errors = []

        for symbol in self.assets:
            if not self.running:
                break

            if symbol not in PUBLIC_SYMBOLS:
                with self.lock:
                    self.symbol_results[symbol] = {
                        "status": "WAIT",
                        "received": 0,
                        "saved": 0,
                        "candles": [],
                        "last_price": None,
                        "reason": "Keyless feed does not support this pair"
                    }
                continue

            try:
                candles = self.fetch(symbol)

                completed = [
                    c for c in candles if c["complete"]
                ]

                saved = self.store.add_many(
                    symbol, completed
                )

                total_saved += saved

                latest = completed[-1] if completed else None
                age = (
                    int(time.time()) - latest["time"]
                    if latest else None
                )

                fresh = (
                    latest is not None
                    and age is not None
                    and 0 <= age <= MAX_AGE
                )

                with self.lock:
                    self.symbol_results[symbol] = {
                        "status": "CONNECTED" if fresh else "WAIT",
                        "received": len(candles),
                        "saved": saved,
                        "candles": candles,
                        "last_price": (
                            latest["close"] if latest else None
                        ),
                        "last_time": (
                            latest["time"] if latest else None
                        ),
                        "age_seconds": age,
                        "reason": (
                            "Fresh completed candle"
                            if fresh else
                            "No fresh completed candle; signal must WAIT"
                        )
                    }

            except Exception as exc:
                errors.append(symbol + ": " + str(exc))
                log.exception("Feed error for %s", symbol)

                with self.lock:
                    self.symbol_results[symbol] = {
                        "status": "WAIT",
                        "received": 0,
                        "saved": 0,
                        "candles": [],
                        "last_price": None,
                        "reason": str(exc)
                    }

            time.sleep(2)

        with self.lock:
            self.last_update = int(time.time())
            self.last_request = self.last_update
            self.last_saved = total_saved
            self.last_error = "; ".join(errors) if errors else None

            if any(
                x["status"] == "CONNECTED"
                for x in self.symbol_results.values()
            ):
                self.status = "CONNECTED"
            else:
                self.status = "WAIT"

        return total_saved

    def _worker(self):
        while self.running:
            try:
                self.scan_once()
            except Exception:
                log.exception("Feed worker failed")

            for _ in range(POLL_SECONDS):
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
            name="otc-public-feed"
        )
        self.thread.start()

        log.info(
            "Keyless OTC feed started; poll=%s seconds",
            POLL_SECONDS
        )

    def stop(self):
        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=3)

    def get_status(self):
        return self.state()

    def state(self):
        with self.lock:
            return {
                "status": self.status,
                "last_error": self.last_error,
                "last_request": self.last_request,
                "last_update": self.last_update,
                "last_saved": self.last_saved,
                "poll_seconds": POLL_SECONDS,
                "live_ticks": 0,
                "live_stream_available": False,
                "keys_configured": 0,
                "retry_after": 0,
                "symbol_results": dict(self.symbol_results),
                "otcharts_status": "DISABLED",
                "data_mode": "KEYLESS_PUBLIC_CANDLES"
            }
