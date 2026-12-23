import os
import time
import logging
import threading
import requests

log = logging.getLogger("OTCFeed")

BASE_URL = os.getenv("OTCFEED_BASE_URL", "https://otcfeed.com").rstrip("/")
API_KEY = os.getenv("OTCFEED_API_KEY", "")

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PERIOD = 60
POLL_INTERVAL = max(
    300,
    int(os.getenv("OTCFEED_POLL_SECONDS", "420"))
)

class MultiFeed:
    def __init__(self, assets=None, periods=None, store=None):
        self.assets = assets or SYMBOLS
        self.periods = periods or [PERIOD]
        self.store = store

        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {API_KEY}",
            "Accept": "application/json",
            "User-Agent": "QX-Quant-Dashboard/1.0",
        })

        self.running = False
        self.thread = None
        self.lock = threading.RLock()

        self.connection = "DISCONNECTED"
        self.last_error = ""
        self.last_request = 0

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
        completed_only=True
    ):
        if self.store is None:
            return []

        try:
            return self.store.get_candles(
                asset,
                period,
                limit=limit,
                completed_only=completed_only
            )
        except TypeError:
            try:
                return self.store.get_candles(
                    asset,
                    period,
                    limit=limit
                )
            except Exception as exc:
                self.last_error = str(exc)
                return []
        except Exception as exc:
            self.last_error = str(exc)
            return []

    def fetch_symbol(self, symbol):
        if not API_KEY:
            self.last_error = "OTCFEED_API_KEY is missing"
            self.connection = "ERROR"
            return 0

        url = f"{BASE_URL}/v1/candles"

        try:
            response = self.session.get(
                url,
                params={
                    "symbol": symbol,
                    "tf": "1m",
                    "limit": 200,
                },
                timeout=20,
            )

            if response.status_code == 429:
                self.connection = "RATE_LIMITED"
                self.last_error = "OTCFeed daily request limit reached"
                return 0

            if response.status_code in (401, 403):
                self.connection = "ERROR"
                self.last_error = "OTCFeed authentication or plan error"
                return 0

            response.raise_for_status()
            payload = response.json()

            candles = payload.get("candles", [])
            if isinstance(payload, dict) and not candles:
                candles = payload.get("data", [])

            saved = 0

            for candle in candles:
                if not isinstance(candle, dict):
                    continue

                if candle.get("complete") is False:
                    continue

                try:
                    normalized = {
                        "timestamp": int(
                            candle.get("timestamp", candle.get("time"))
                        ),
                        "open": float(candle["open"]),
                        "high": float(candle["high"]),
                        "low": float(candle["low"]),
                        "close": float(candle["close"]),
                    }

                    if self.store:
                        self.store.save_candle(
                            symbol,
                            PERIOD,
                            normalized
                        )
                        saved += 1

                except (KeyError, TypeError, ValueError):
                    continue

            self.connection = "CONNECTED"
            self.last_error = ""
            self.last_request = int(time.time())

            return saved

        except requests.RequestException as exc:
            self.connection = "ERROR"
            self.last_error = str(exc)
            log.exception("OTCFeed request failed for %s", symbol)
            return 0

        except Exception as exc:
            self.connection = "ERROR"
            self.last_error = str(exc)
            log.exception("OTCFeed processing failed for %s", symbol)
            return 0

    def poll_once(self):
        total = 0

        for symbol in self.assets:
            if not self.running:
                break

            total += self.fetch_symbol(symbol)

        return total

    def _worker(self):
        while self.running:
            try:
                self.poll_once()
            except Exception as exc:
                self.connection = "ERROR"
                self.last_error = str(exc)
                log.exception("OTCFeed worker failed")

            time.sleep(POLL_INTERVAL)

    def connect(self):
        if self.running:
            return True

        self.running = True
        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="OTCFeedWorker",
        )
        self.thread.start()
        return True

    def disconnect(self):
        self.running = False
        self.connection = "DISCONNECTED"

    def get_status(self):
        return {
            "connection": self.connection,
            "last_error": self.last_error,
            "last_request": self.last_request,
        }