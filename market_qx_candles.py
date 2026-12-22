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

# Safer free-plan polling interval:
# 5 requests every 450 seconds = about 960 requests/day.
POLL_INTERVAL = max(
    450,
    int(os.getenv("OTCFEED_POLL_SECONDS", "450"))
)

RATE_LIMIT_COOLDOWN = 3600


class OTCFeedError(Exception):
    pass


class RateLimitError(OTCFeedError):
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

        self.api_key = os.getenv(
            "OTCFEED_API_KEY",
            ""
        )

        self.venue = os.getenv(
            "OTCHARTS_VENUE",
            VENUE
        )

        self.rate_limited_until = 0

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
                "Only M1 candles are supported"
            )

        url = self.base_url + "/v1/candles"

        try:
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
        except requests.RequestException as exc:
            raise OTCFeedError(
                "Network error for "
                + symbol + ": " + str(exc)
            )

        if response.status_code == 429:
            raise RateLimitError(
                "OTCFeed rate limit reached"
            )

        try:
            data = response.json()
        except ValueError:
            raise OTCFeedError(
                "Non-JSON response: HTTP "
                + str(response.status_code)
            )

        if response.status_code != 200:
            if isinstance(data, dict):
                message = data.get("error", data)
            else:
                message = data

            raise OTCFeedError(
                "HTTP "
                + str(response.status_code)
                + ": "
                + str(message)
            )

        if not isinstance(data, dict):
            raise OTCFeedError(
                "Invalid API response for " + symbol
            )

        if data.get("ok") is not True:
            raise OTCFeedError(
                str(data.get(
                    "error",
                    "Invalid OTCFeed response"
                ))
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
                float,
                (op, hi, lo, cl)
            )

            if not all(
                math.isfinite(x)
                for x in (op, hi, lo, cl)
            ):
                return None

            if hi < max(op, cl):
                return None

            if lo > min(op, cl):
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

        except (
            TypeError,
            ValueError,
            OverflowError
        ):
            return None

    def fetch_candles(
        self,
        symbol,
        period=60,
        limit=200
    ):

        data = self._request(
            symbol,
            period,
            limit
        )

        rows = data.get("candles", [])

        if not isinstance(rows, list):
            raise OTCFeedError(
                "Invalid candles field: " + symbol
            )

        saved = 0

        for raw in rows:
            candle = self._normalize(raw)

            if candle is None:
                continue

            try:
                if self.store.save_candle(
                    symbol,
                    period,
                    candle
                ):
                    saved += 1
            except Exception as exc:
                log.exception(
                    "Candle save failed: %s",
                    symbol
                )
                raise OTCFeedError(
                    "Candle save failed for "
                    + symbol + ": " + str(exc)
                )

        log.info(
            "OTCFeed %s received=%s saved=%s",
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

    def _wait(self, seconds):

        end_time = time.monotonic() + seconds

        while self.running:
            remaining = end_time - time.monotonic()

            if remaining <= 0:
                break

            time.sleep(min(remaining, 1))

    def _loop(self):

        while self.running:

            if time.time() < self.rate_limited_until:
                remaining = int(
                    self.rate_limited_until - time.time()
                )

                self.connection = "RATE_LIMITED"

                log.warning(
                    "OTCFeed cooldown: %s seconds",
                    remaining
                )

                self._wait(remaining)
                continue

            total = 0
            success_count = 0
            errors = []

            for symbol in self.assets:

                if not self.running:
                    break

                for period in self.periods:

                    if not self.running:
                        break

                    try:
                        saved = self.fetch_candles(
                            symbol,
                            period,
                            limit=200
                        )

                        total += saved
                        success_count += 1

                    except RateLimitError as exc:

                        self.last_error = str(exc)
                        self.connection = "RATE_LIMITED"

                        self.rate_limited_until = (
                            time.time()
                            + RATE_LIMIT_COOLDOWN
                        )

                        log.error(
                            "Rate limit reached. "
                            "Stopping requests for cooldown."
                        )

                        break

                    except Exception as exc:

                        errors.append(
                            symbol + ": " + str(exc)
                        )

                        log.exception(
                            "Pair fetch failed: %s",
                            symbol
                        )

                    # Small gap between requests.
                    self._wait(3)

                if self.rate_limited_until > time.time():
                    break

            if self.rate_limited_until > time.time():
                pass

            elif success_count > 0:
                self.connection = "CONNECTED"

                if errors:
                    self.last_error = " | ".join(errors)
                else:
                    self.last_error = None

                log.info(
                    "OTCFeed cycle complete: "
                    "successful=%s saved=%s errors=%s",
                    success_count,
                    total,
                    len(errors)
                )

            else:
                self.connection = "ERROR"

                if errors:
                    self.last_error = " | ".join(errors)
                else:
                    self.last_error = (
                        "No successful candle requests"
                    )

            self._wait(POLL_INTERVAL)

    def start(self):

        if self.running:
            return

        self.running = True

        self.thread = threading.Thread(
            target=self._loop,
            daemon=True,
            name="OTCFeedWorker"
        )

        self.thread.start()

        log.info(
            "OTCFeed started. Poll interval=%s seconds",
            POLL_INTERVAL
        )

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