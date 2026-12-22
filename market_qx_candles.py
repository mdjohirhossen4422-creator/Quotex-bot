import os
import time
import logging
import threading
import math
import requests

from candle_store import CandleStore

log = logging.getLogger("OTCFeed")

VENUE = os.getenv("OTCHARTS_VENUE", "quotex")

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PERIOD = 60

# Free API: 2000 requests/day.
# Five symbols every 220 seconds stays below that limit.
POLL_INTERVAL = int(os.getenv("OTCFEED_POLL_SECONDS", "220"))


class OTCFeedError(Exception):
    pass


class MultiFeed:
    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True,
        store=None
    ):
        self.assets = assets or SYMBOLS
        self.periods = periods or [60]
        self.wait_instruments = wait_instruments
        self.verbose = verbose

        self.store = store or CandleStore()
        self.session = requests.Session()

        self.running = False
        self.thread = None
        self.last_error = None
        self.connection = "DISCONNECTED"

        self.base_url = os.getenv(
            "OTCFEED_BASE_URL",
            "https://otcfeed.com"
        ).rstrip("/")

        self.api_key = os.getenv("OTCFEED_API_KEY", "")
        self.venue = os.getenv("OTCHARTS_VENUE", VENUE)

    def _headers(self):
        headers = {
            "Accept": "application/json",
            "User-Agent": "QX-Quant/1.0"
        }

        if self.api_key:
            headers["Authorization"] = (
                "Bearer " + self.api_key
            )

        return headers

    def _request(self, symbol, period, limit=200):
        if not self.api_key:
            raise OTCFeedError(
                "OTCFEED_API_KEY is missing in Render"
            )

        if int(period) != 60:
            raise OTCFeedError(
                "This feed currently supports M1 only"
            )

        url = self.base_url + "/v1/candles"

        response = self.session.get(
            url,
            params={
                "symbol": symbol,
                "tf": "1m",
                "limit": int(limit)
            },
            headers=self._headers(),
            timeout=25
        )

        try:
            data = response.json()
        except ValueError:
            raise OTCFeedError(
                "OTCFeed returned non-JSON response: "
                + str(response.status_code)
            )

        if response.status_code == 429:
            raise OTCFeedError(
                "OTCFeed rate limit reached. Wait before retrying."
            )

        if response.status_code != 200:
            raise OTCFeedError(
                "OTCFeed HTTP "
                + str(response.status_code)
                + ": "
                + str(data.get("error", data))
            )

        if not isinstance(data, dict) or data.get("ok") is not True:
            raise OTCFeedError(
                str(data.get("error", "Invalid OTCFeed response"))
            )

        return data

    def _normalize(self, row):
        if not isinstance(row, dict):
            return None

        try:
            if row.get("complete") is False:
                return None

            ts = row.get(
                "time",
                row.get("timestamp", row.get("t"))
            )

            op = row.get("open", row.get("o"))
            hi = row.get("high", row.get("h"))
            lo = row.get("low", row.get("l"))
            cl = row.get("close", row.get("c"))

            if any(
                value is None
                for value in (ts, op, hi, lo, cl)
            ):
                return None

            ts = int(float(ts))

            if ts > 10_000_000_000:
                ts //= 1000

            op, hi, lo, cl = map(
                float, (op, hi, lo, cl)
            )

            if not all(
                math.isfinite(x)
                for x in (op, hi, lo, cl)
            ):
                return None

            if hi < max(op, cl) or lo > min(op, cl):
                return None

            if hi < lo:
                return None

            return {
                "timestamp": ts,
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl
            }

        except (TypeError, ValueError, OverflowError):
            return None

    def fetch_candles(self, symbol, period=60, limit=200):
        data = self._request(
            symbol,
            period,
            limit
        )

        rows = data.get("candles", [])

        if not isinstance(rows, list):
            raise OTCFeedError(
                "Invalid candles field for " + symbol
            )

        saved = 0

        for raw in rows:
            candle = self._normalize(raw)

            if candle is None:
                continue

            if self.store.save_candle(
                symbol,
                period,
                candle
            ):
                saved += 1

        log.info(
            "OTCFeed %s: received=%s saved=%s",
            symbol,
            len(rows),
            saved
        )

        return saved

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
        completed_only=True,
        **kwargs
    ):
        return self.store.get_candles(
            asset,
            period=period,
            limit=limit,
            completed_only=completed_only
        )

    def _loop(self):
        while self.running:
            try:
                total = 0

                for symbol in self.assets:
                    if not self.running:
                        break

                    for period in self.periods:
                        total += self.fetch_candles(
                            symbol,
                            period,
                            limit=200
                        )

                self.connection = "CONNECTED"
                self.last_error = None

                log.info(
                    "OTCFeed cycle complete. Saved=%s",
                    total
                )

            except Exception as exc:
                self.connection = "ERROR"
                self.last_error = str(exc)

                log.exception("OTCFeed error")

            # Free-plan request limit protection.
            for _ in range(POLL_INTERVAL):
                if not self.running:
                    break
                time.sleep(1)

    def start(self):
        if self.running:
            return

        self.running = True

        self.thread = threading.Thread(
            target=self._loop,
            daemon=True
        )
        self.thread.start()

    def stop(self):
        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=5)

        self.session.close()
        self.connection = "DISCONNECTED"

    @property
    def candle_count(self):
        return self.store.count()

    @property
    def tick_count(self):
        return 0