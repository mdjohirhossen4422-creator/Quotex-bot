import json
import time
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

POLL_SECONDS = 60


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

        url = BASE_URL + "?" + params

        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "QX-QUANT/1.0",
                "Accept": "application/json"
            }
        )

        with urllib.request.urlopen(req, timeout=15) as response:
            data = json.loads(
                response.read().decode("utf-8")
            )

        if not isinstance(data, dict):
            raise RuntimeError("Invalid API response")

        if not data.get("ok"):
            raise RuntimeError("Public feed returned no data")

        if data.get("symbol") != symbol:
            raise RuntimeError("Symbol mismatch")

        result = []

        for c in data.get("candles", []):
            try:
                item = {
                    "time": int(c["time"]),
                    "open": float(c["open"]),
                    "high": float(c["high"]),
                    "low": float(c["low"]),
                    "close": float(c["close"]),
                    "complete": bool(c.get("complete", False))
                }

                if item["time"] > 10_000_000_000:
                    item["time"] //= 1000

                if item["time"] <= 0:
                    continue

                if min(
                    item["open"],
                    item["high"],
                    item["low"],
                    item["close"]
                ) <= 0:
                    continue

                if item["high"] < max(
                    item["open"],
                    item["low"],
                    item["close"]
                ):
                    continue

                if item["low"] > min(
                    item["open"],
                    item["high"],
                    item["close"]
                ):
                    continue

                result.append(item)

            except (ValueError, TypeError, KeyError):
                continue

        result.sort(key=lambda x: x["time"])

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
                    c for c in candles
                    if c["complete"]
                ]

                saved = self.store.add_many(
                    symbol,
                    completed
                )

                total_saved += saved

                latest = candles[-1]

                with self.lock:
                    self.symbol_results[symbol] = {
                        "status": "PUBLIC_PREVIEW",
                        "received": len(candles),
                        "saved": saved,
                        "candles": candles,
                        "last_price": latest["close"],
                        "last_time": latest["time"],
                        "reason": "Public candle preview; no live stream"
                    }

            except Exception as exc:
                errors.append(symbol + ": " + str(exc))

                log.error("%s: %s", symbol, exc)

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

            if errors:
                self.last_error = "; ".join(errors)
            else:
                self.last_error = None

            if any(
                x["status"] == "PUBLIC_PREVIEW"
                for x in self.symbol_results.values()
            ):
                self.status = "PUBLIC_PREVIEW"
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

        log.info("Keyless public OTC feed started")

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
                "data_mode": "KEYLESS_PUBLIC_PREVIEW"
            }
