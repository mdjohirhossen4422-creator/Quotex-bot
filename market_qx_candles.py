import os
import time
import logging
import threading
import requests

log = logging.getLogger("OTCFeed")

BASE_URL = os.getenv(
    "OTCFEED_BASE_URL",
    "https://otcfeed.com"
).rstrip("/")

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
            "User-Agent": "QX-Quant/1.0",
        })

        self.running = False
        self.thread = None
        self.lock = threading.RLock()

        self.connection = "DISCONNECTED"
        self.last_error = ""
        self.last_request = 0
        self.total_saved = 0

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
                log.exception("Candle read failed: %s", asset)
                return []
        except Exception as exc:
            self.last_error = str(exc)
            log.exception("Candle read failed: %s", asset)
            return []

    def fetch_symbol(self, symbol):

        if not API_KEY:
            self.connection = "ERROR"
            self.last_error = "OTCFEED_API_KEY is missing"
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
                timeout=25,
            )

            if response.status_code == 429:
                self.connection = "RATE_LIMITED"
                self.last_error = "OTCFeed daily request limit reached"
                log.warning(self.last_error)
                return 0

            if response.status_code in (401, 403):
                self.connection = "ERROR"
                self.last_error = "OTCFeed authentication or plan error"
                log.error("%s: HTTP %s", symbol, response.status_code)
                return 0

            response.raise_for_status()
            payload = response.json()

            if isinstance(payload, list):
                candles = payload
            elif isinstance(payload, dict):
                candles = payload.get("candles")
                if candles is None:
                    candles = payload.get("data", [])
            else:
                candles = []

            saved = 0

            for candle in candles or []:
                if not isinstance(candle, dict):
                    continue

                if candle.get("complete") is False:
                    continue

                try:
                    timestamp = candle.get(
                        "timestamp",
                        candle.get("time")
                    )

                    normalized = {
                        "timestamp": int(timestamp),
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
                    log.warning(
                        "Invalid candle skipped: %s",
                        symbol
                    )

            self.connection = "CONNECTED"
            self.last_error = ""
            self.last_request = int(time.time())
            self.total_saved += saved

            log.info(
                "%s | received=%s saved=%s",
                symbol,
                len(candles or []),
                saved
            )

            return saved

        except requests.RequestException as exc:
            self.connection = "ERROR"
            self.last_error = str(exc)
            log.exception("OTCFeed request failed: %s", symbol)
            return 0

        except Exception as exc:
            self.connection = "ERROR"
            self.last_error = str(exc)
            log.exception("OTCFeed processing failed: %s", symbol)
            return 0

    def poll_once(self):

        total = 0

        for symbol in self.assets:

            if not self.running:
                break

            if self.connection == "RATE_LIMITED":
                break

            total += self.fetch_symbol(symbol)

            if self.connection == "RATE_LIMITED":
                break

        return total

    def _worker(self):

        log.info("OTCFeed worker started.")

        while self.running:

            try:
                self.poll_once()

            except Exception as exc:
                self.connection = "ERROR"
                self.last_error = str(exc)
                log.exception("OTCFeed worker failed")

            if self.running:
                time.sleep(POLL_INTERVAL)

        log.info("OTCFeed worker stopped.")

    def connect(self):

        if self.running:
            return True

        self.running = True

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="OTCFeedWorker"
        )

        self.thread.start()

        log.info(
            "OTCFeed started. Priority=%s Poll=%ss",
            self.assets,
            POLL_INTERVAL
        )

        return True

    def start(self):
        return self.connect()

    def disconnect(self):

        self.running = False
        self.connection = "DISCONNECTED"

        return True

    def stop(self):
        return self.disconnect()

    def get_status(self):

        return {
            "connection": self.connection,
            "last_error": self.last_error,
            "last_request": self.last_request,
            "total_saved": self.total_saved,
        }