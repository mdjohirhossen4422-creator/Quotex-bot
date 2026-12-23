import os
import time
import logging
import threading
import requests

log = logging.getLogger("OTCFeed")

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

BASE_URL = os.getenv(
    "OTCFEED_BASE_URL",
    "https://otcfeed.com"
).rstrip("/")

API_KEY = os.getenv(
    "OTCFEED_API_KEY", ""
).strip()

POLL_SECONDS = max(
    900, int(os.getenv("OTCFEED_POLL_SECONDS", "900"))
)


class MultiFeed:
    def __init__(self, assets=None, periods=None, store=None):
        self.assets = assets or SYMBOLS
        self.periods = periods or [60]
        self.store = store
        self.running = False
        self.thread = None
        self.status = "NOT_STARTED"
        self.last_error = ""
        self.last_request = None
        self.last_update = None
        self.lock = threading.RLock()
        self.session = requests.Session()

    def fetch(self, symbol):
        if not API_KEY:
            raise RuntimeError("OTCFEED_API_KEY missing")

        response = self.session.get(
            BASE_URL + "/v1/candles",
            headers={
                "Authorization": f"Bearer {API_KEY}"
            },
            params={
                "symbol": symbol,
                "tf": "1m",
                "limit": 200
            },
            timeout=30
        )

        self.last_request = int(time.time())

        if response.status_code == 429:
            raise RuntimeError(
                "OTCFeed daily rate limit reached"
            )

        response.raise_for_status()
        payload = response.json()

        rows = payload.get("candles", [])

        if not isinstance(rows, list):
            raise RuntimeError(
                "Unexpected OTCFeed candle response"
            )

        saved = 0

        for row in rows:
            timestamp = row.get(
                "time", row.get("timestamp")
            )

            if timestamp is None:
                continue

            timestamp = int(timestamp)

            if timestamp > 10_000_000_000:
                timestamp //= 1000

            if not row.get("complete", True):
                continue

            ok = self.store.add_candle(
                symbol=symbol,
                timestamp=timestamp,
                open=row.get("open"),
                high=row.get("high"),
                low=row.get("low"),
                close=row.get("close"),
                volume=row.get("volume", 0),
                complete=True
            )

            saved += int(ok)

        return saved

    def scan_once(self):
        total = 0

        for symbol in self.assets:
            try:
                total += self.fetch(symbol)

            except Exception as exc:
                self.last_error = str(exc)
                self.status = (
                    "RATE_LIMITED"
                    if "limit" in str(exc).lower()
                    else "ERROR"
                )
                log.exception("Fetch failed: %s", symbol)

                if self.status == "RATE_LIMITED":
                    break

        if not self.last_error:
            self.status = "CONNECTED"

        self.last_update = int(time.time())
        return total

    def worker(self):
        while self.running:
            self.scan_once()

            for _ in range(POLL_SECONDS):
                if not self.running:
                    break
                time.sleep(1)

    def start(self):
        if self.running:
            return

        self.running = True
        self.thread = threading.Thread(
            target=self.worker,
            daemon=True
        )
        self.thread.start()

    def stop(self):
        self.running = False

    def state(self):
        return {
            "status": self.status,
            "error": self.last_error,
            "last_request": self.last_request,
            "last_update": self.last_update
        }