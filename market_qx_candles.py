import os
import time
import logging
import threading
import requests

log = logging.getLogger("OTCFeed")

BASE_URL = "https://otcfeed.com"
PERIOD = 60
TIMEFRAME = "1m"

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

POLL_SECONDS = max(
    60, int(os.getenv("OTCFEED_POLL_SECONDS", "900"))
)


class MultiFeed:
    def __init__(self, assets=None, periods=None, store=None):
        self.assets = assets or SYMBOLS
        self.periods = periods or [PERIOD]
        self.store = store

        self.running = False
        self.thread = None
        self.status = "NOT_STARTED"
        self.last_error = ""
        self.last_request = None
        self.last_update = None
        self.last_saved = 0

        self.lock = threading.RLock()
        self.session = requests.Session()

    def _key(self):
        # Use one authorized key. Do not rotate free keys
        # to bypass provider limits.
        return os.getenv("OTCFEED_API_KEY", "").strip()

    def fetch(self, symbol):
        key = self._key()

        if not key:
            raise RuntimeError(
                "OTCFEED_API_KEY is missing in Render Environment"
            )

        response = self.session.get(
            BASE_URL + "/v1/candles",
            params={
                "symbol": symbol,
                "tf": TIMEFRAME,
                "limit": 200
            },
            headers={
                "Authorization": "Bearer " + key,
                "Accept": "application/json"
            },
            timeout=25
        )

        self.last_request = int(time.time())

        try:
            data = response.json()
        except ValueError:
            data = {}

        if response.status_code == 401:
            raise RuntimeError(
                "401 Unauthorized: API key is invalid or revoked. "
                "Replace the key in OTCFeed Account and Render."
            )

        if response.status_code == 403:
            raise RuntimeError(
                "403 Forbidden: this endpoint is not available "
                "for the current API plan."
            )

        if response.status_code == 429:
            raise RuntimeError(
                "429 Rate limit: OTCFeed request limit reached. "
                "Wait for the provider reset."
            )

        if not response.ok:
            message = data.get("error", response.text[:200])
            raise RuntimeError(
                f"OTCFeed HTTP {response.status_code}: {message}"
            )

        if data.get("ok") is not True:
            raise RuntimeError(
                "OTCFeed response error: " +
                str(data.get("error", "Unknown API response"))
            )

        rows = data.get("candles")

        if not isinstance(rows, list):
            raise RuntimeError(
                "Invalid API response: candles list missing"
            )

        saved = 0

        for row in rows:
            if not isinstance(row, dict):
                continue

            if row.get("complete") is not True:
                continue

            try:
                timestamp = int(row["time"])

                if timestamp > 10_000_000_000:
                    timestamp //= 1000

                # Reject future or implausibly old timestamps.
                if timestamp > int(time.time()) + 60:
                    continue

                if self.store.add_candle(
                    symbol=symbol,
                    timestamp=timestamp,
                    open=row["open"],
                    high=row["high"],
                    low=row["low"],
                    close=row["close"],
                    volume=row.get("volume", 0),
                    complete=True
                ):
                    saved += 1

            except (KeyError, TypeError, ValueError):
                log.warning(
                    "Invalid candle row received for %s", symbol
                )

        return saved

    def scan_once(self):
        total = 0
        errors = []

        for symbol in self.assets:
            try:
                saved = self.fetch(symbol)
                total += saved
                log.info(
                    "Candle fetch successful: %s saved=%s",
                    symbol, saved
                )

            except Exception as exc:
                message = f"{symbol}: {exc}"
                errors.append(message)
                log.error("Candle fetch failed: %s", message)

                # Authentication and rate-limit errors affect
                # the whole account, so stop the batch.
                if "401" in str(exc) or "429" in str(exc):
                    break

        with self.lock:
            self.last_saved = total
            self.last_update = int(time.time())

            if errors:
                self.last_error = " | ".join(errors)
                if "401" in self.last_error:
                    self.status = "AUTH_ERROR"
                elif "429" in self.last_error:
                    self.status = "RATE_LIMITED"
                else:
                    self.status = "ERROR"
            else:
                self.last_error = ""
                self.status = "CONNECTED"

        return total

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
            name="otcfeed-worker"
        )
        self.thread.start()

    def stop(self):
        self.running = False

    def state(self):
        with self.lock:
            return {
                "status": self.status,
                "last_error": self.last_error,
                "last_request": self.last_request,
                "last_update": self.last_update,
                "last_saved": self.last_saved,
                "poll_seconds": POLL_SECONDS
            }