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

REQUEST_TIMEOUT = 25


class MultiFeed:

    def __init__(self, assets=None, periods=None, store=None):
        self.assets = list(assets or SYMBOLS)
        self.periods = list(periods or [PERIOD])
        self.store = store

        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {API_KEY}",
            "Accept": "application/json",
            "User-Agent": "QX-Quant/2.0",
        })

        self.running = False
        self.thread = None
        self.lock = threading.RLock()

        self.connection = "DISCONNECTED"
        self.last_error = ""
        self.last_request = 0
        self.total_saved = 0
        self.last_success = 0

        self.rate_limited_until = 0

    # ---------------------------------------------
    # CANDLE STORAGE
    # ---------------------------------------------

    def save_candle(self, symbol, candle, period=60):

        if self.store is None:
            return False

        try:
            timestamp = candle.get(
                "time",
                candle.get("timestamp")
            )

            if timestamp is None:
                return False

            timestamp = int(float(timestamp))

            if timestamp <= 0:
                return False

            o = float(candle["open"])
            h = float(candle["high"])
            l = float(candle["low"])
            c = float(candle["close"])

            if min(o, h, l, c) <= 0:
                return False

            if h < max(o, c, l):
                return False

            if l > min(o, c, h):
                return False

            # Compatible with supplied CandleStore
            saved = self.store.add_candle(
                symbol=symbol,
                timestamp=timestamp,
                open=o,
                high=h,
                low=l,
                close=c,
                period=period
            )

            return bool(saved)

        except Exception:
            log.exception("Candle save failed: %s", symbol)
            return False

    # ---------------------------------------------
    # READ CANDLES
    # ---------------------------------------------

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
                period=period,
                limit=limit,
                completed_only=completed_only
            )

        except Exception:
            log.exception("Candle read failed: %s", asset)
            self.last_error = "Candle database read failed"
            return []

    # ---------------------------------------------
    # API REQUEST
    # ---------------------------------------------

    def fetch_symbol(self, symbol):

        if not API_KEY:
            self.connection = "ERROR"
            self.last_error = "OTCFEED_API_KEY is missing"
            return 0

        if time.time() < self.rate_limited_until:
            self.connection = "RATE_LIMITED"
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
                timeout=REQUEST_TIMEOUT
            )

            self.last_request = int(time.time())

            if response.status_code == 429:
                self.connection = "RATE_LIMITED"
                self.last_error = "OTCFeed API rate limit reached"

                # Stop requests for a while; do not hammer the API.
                self.rate_limited_until = time.time() + 3600

                log.warning(
                    "OTCFeed rate limited. Pausing requests."
                )
                return 0

            if response.status_code in (401, 403):
                self.connection = "ERROR"
                self.last_error = (
                    f"OTCFeed authentication/plan error: "
                    f"HTTP {response.status_code}"
                )
                log.error(self.last_error)
                return 0

            if response.status_code == 404:
                self.connection = "ERROR"
                self.last_error = (
                    f"OTCFeed endpoint or symbol not found: {symbol}"
                )
                log.error(self.last_error)
                return 0

            response.raise_for_status()

            payload = response.json()

            if isinstance(payload, list):
                candles = payload

            elif isinstance(payload, dict):
                if payload.get("ok") is False:
                    raise RuntimeError(
                        payload.get("error", "API returned ok=false")
                    )

                candles = payload.get(
                    "candles",
                    payload.get("data", [])
                )

            else:
                candles = []

            if not isinstance(candles, list):
                candles = []

            saved = 0
            skipped = 0

            for candle in candles:

                if not isinstance(candle, dict):
                    skipped += 1
                    continue

                # Ignore incomplete candle
                if candle.get("complete") is False:
                    skipped += 1
                    continue

                if self.save_candle(
                    symbol,
                    candle,
                    PERIOD
                ):
                    saved += 1
                else:
                    skipped += 1

            self.connection = "CONNECTED"
            self.last_error = ""
            self.last_success = int(time.time())
            self.total_saved += saved

            log.info(
                "%s | received=%d saved=%d skipped=%d",
                symbol,
                len(candles),
                saved,
                skipped
            )

            return saved

        except requests.RequestException as exc:
            self.connection = "ERROR"
            self.last_error = str(exc)

            log.exception(
                "OTCFeed HTTP request failed: %s",
                symbol
            )
            return 0

        except Exception as exc:
            self.connection = "ERROR"
            self.last_error = str(exc)

            log.exception(
                "OTCFeed processing failed: %s",
                symbol
            )
            return 0

    # ---------------------------------------------
    # POLL ALL SYMBOLS
    # ---------------------------------------------

    def poll_once(self):

        total = 0

        if time.time() < self.rate_limited_until:
            self.connection = "RATE_LIMITED"
            return 0

        for symbol in self.assets:

            if not self.running:
                break

            if time.time() < self.rate_limited_until:
                self.connection = "RATE_LIMITED"
                break

            total += self.fetch_symbol(symbol)

            if self.connection in ("ERROR", "RATE_LIMITED"):
                break

        return total

    # ---------------------------------------------
    # BACKGROUND WORKER
    # ---------------------------------------------

    def _worker(self):

        log.info(
            "OTCFeed worker started. Poll=%ss",
            POLL_INTERVAL
        )

        while self.running:

            try:
                self.poll_once()

            except Exception:
                self.connection = "ERROR"
                log.exception("OTCFeed worker error")

            # Sleep in small intervals so stop() responds quickly.
            remaining = POLL_INTERVAL

            while self.running and remaining > 0:
                step = min(remaining, 2)
                time.sleep(step)
                remaining -= step

        log.info("OTCFeed worker stopped")

    # ---------------------------------------------
    # START
    # ---------------------------------------------

    def connect(self):

        with self.lock:

            if self.running:
                return True

            if not API_KEY:
                self.connection = "ERROR"
                self.last_error = "OTCFEED_API_KEY is missing"
                log.error(self.last_error)
                return False

            self.running = True
            self.connection = "CONNECTING"

            self.thread = threading.Thread(
                target=self._worker,
                daemon=True,
                name="OTCFeedWorker"
            )

            self.thread.start()

            log.info(
                "OTCFeed started. Symbols=%s Poll=%ss",
                self.assets,
                POLL_INTERVAL
            )

            return True

    def start(self):
        return self.connect()

    # ---------------------------------------------
    # STOP
    # ---------------------------------------------

    def disconnect(self):

        with self.lock:
            self.running = False
            self.connection = "DISCONNECTED"

        return True

    def stop(self):
        return self.disconnect()

    # ---------------------------------------------
    # STATUS
    # ---------------------------------------------

    def get_status(self):

        return {
            "connection": self.connection,
            "last_error": self.last_error,
            "last_request": self.last_request,
            "last_success": self.last_success,
            "total_saved": self.total_saved,
            "running": self.running,
            "rate_limited_until": int(
                self.rate_limited_until
            ),
        }