#!/usr/bin/env python3
"""
QX QUANT - OTCFeed M1 Candle Provider

Free API:
- 15-minute delayed candles
- REST API only
- No live tick stream
- Daily request limit applies

No fake candles or fabricated ticks.
"""

import os
import json
import time
import logging
import threading
import urllib.request
import urllib.parse
import urllib.error

from datetime import datetime, timezone, timedelta

log = logging.getLogger("OTCFeed")


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_URL = "https://otcfeed.com"

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PERIOD = 60
TIMEFRAME = "1m"
CANDLE_LIMIT = 200

# Five pairs, minimum 300 seconds:
# approximately 1440 requests/day at minimum interval.
POLL_INTERVAL = max(
    300,
    int(os.getenv("OTCFEED_POLL_SECONDS", "420"))
)

REQUEST_TIMEOUT = 25

# Generic 429 cooldown
RATE_LIMIT_COOLDOWN = 120

# Daily free-plan limit resets at 00:00 UTC
DAILY_LIMIT_COOLDOWN = True


class FeedHTTPError(Exception):
    def __init__(self, status, message):
        self.status = status
        self.message = message
        super().__init__(
            f"HTTP {status}: {message}"
        )


class MultiFeed:

    def __init__(
        self,
        store,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True
    ):
        self.store = store

        self.assets = list(
            assets or SYMBOLS
        )

        self.periods = list(
            periods or [PERIOD]
        )

        self.verbose = verbose

        self.api_key = os.getenv(
            "OTCFEED_API_KEY", ""
        ).strip()

        self.connection = "DISCONNECTED"
        self.last_error = ""
        self.last_success = None

        self.success_count = 0
        self.failed_count = 0
        self.saved_count = 0

        self._stop_event = threading.Event()
        self._thread = None
        self._lock = threading.RLock()

        self.rate_limited_until = 0

    # --------------------------------------------------
    # STATUS
    # --------------------------------------------------

    @property
    def status(self):
        return self.connection

    @property
    def tick_count(self):
        # REST candle API does not provide tick data.
        return 0

    @property
    def running(self):
        return (
            self._thread is not None
            and self._thread.is_alive()
        )

    def _set_status(self, status, error=""):
        with self._lock:
            self.connection = status
            self.last_error = str(error or "")

        if self.verbose:
            log.info(
                "OTCFeed status: %s | %s",
                status,
                error
            )

    # --------------------------------------------------
    # DAILY RATE LIMIT RESET
    # --------------------------------------------------

    def _seconds_until_utc_reset(self):
        now = datetime.now(timezone.utc)

        tomorrow = (
            now.date() + timedelta(days=1)
        )

        reset_time = datetime(
            tomorrow.year,
            tomorrow.month,
            tomorrow.day,
            0, 0, 5,
            tzinfo=timezone.utc
        )

        return max(
            60,
            int((reset_time - now).total_seconds())
        )

    def _handle_rate_limit(self, message):
        msg = str(message).lower()

        daily_words = (
            "daily",
            "per day",
            "2000",
            "today",
            "daily limit"
        )

        is_daily = any(
            word in msg for word in daily_words
        )

        if DAILY_LIMIT_COOLDOWN and is_daily:
            wait_seconds = (
                self._seconds_until_utc_reset()
            )

            self.rate_limited_until = (
                time.time() + wait_seconds
            )

            self._set_status(
                "RATE_LIMITED",
                "Daily API limit reached. "
                "Waiting for 00:00 UTC reset."
            )

            log.warning(
                "Daily limit reached. Waiting %s seconds.",
                wait_seconds
            )

        else:
            wait_seconds = RATE_LIMIT_COOLDOWN

            self.rate_limited_until = (
                time.time() + wait_seconds
            )

            self._set_status(
                "RATE_LIMITED",
                "API rate limit reached. "
                "Waiting before retry."
            )

            log.warning(
                "Rate limit reached. Waiting %s seconds.",
                wait_seconds
            )

    def _wait(self, seconds):
        end = time.time() + max(0, seconds)

        while not self._stop_event.is_set():
            remaining = end - time.time()

            if remaining <= 0:
                return

            self._stop_event.wait(
                min(remaining, 5)
            )

    # --------------------------------------------------
    # HTTP REQUEST
    # --------------------------------------------------

    def _request(self, path, params=None):

        if not self.api_key:
            raise FeedHTTPError(
                401,
                "OTCFEED_API_KEY is missing in Render Environment."
            )

        query = urllib.parse.urlencode(
            params or {}
        )

        url = BASE_URL + path

        if query:
            url += "?" + query

        request = urllib.request.Request(
            url,
            headers={
                "Authorization": (
                    "Bearer " + self.api_key
                ),
                "Accept": "application/json",
                "User-Agent": "QX-QUANT/1.0"
            },
            method="GET"
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=REQUEST_TIMEOUT
            ) as response:

                raw = response.read().decode(
                    "utf-8",
                    errors="replace"
                )

                data = json.loads(raw)

                if not isinstance(data, dict):
                    raise FeedHTTPError(
                        response.status,
                        "Invalid JSON response."
                    )

                if not data.get("ok", False):
                    raise FeedHTTPError(
                        response.status,
                        data.get(
                            "error",
                            "API returned ok=false"
                        )
                    )

                return data

        except urllib.error.HTTPError as exc:

            try:
                body = exc.read().decode(
                    "utf-8",
                    errors="replace"
                )

                try:
                    error_data = json.loads(body)
                    message = error_data.get(
                        "error", body
                    )
                except Exception:
                    message = body

            except Exception:
                message = str(exc)

            raise FeedHTTPError(
                exc.code,
                message
            )

        except urllib.error.URLError as exc:
            raise RuntimeError(
                "Network error: " + str(exc.reason)
            )

        except TimeoutError:
            raise RuntimeError(
                "OTCFeed request timed out."
            )

    # --------------------------------------------------
    # FETCH ONE SYMBOL
    # --------------------------------------------------

    def fetch_symbol(self, symbol):

        data = self._request(
            "/v1/candles",
            {
                "symbol": symbol,
                "tf": TIMEFRAME,
                "limit": CANDLE_LIMIT
            }
        )

        candles = data.get("candles", [])

        if not isinstance(candles, list):
            raise RuntimeError(
                "Invalid candle list for " + symbol
            )

        saved = 0
        skipped = 0

        for candle in candles:

            if not isinstance(candle, dict):
                skipped += 1
                continue

            # Do not save unfinished candles.
            if candle.get("complete") is False:
                skipped += 1
                continue

            try:
                normalized = {
                    "timestamp": candle.get(
                        "time",
                        candle.get("timestamp")
                    ),
                    "open": candle.get("open"),
                    "high": candle.get("high"),
                    "low": candle.get("low"),
                    "close": candle.get("close")
                }

                ok = self.store.save_candle(
                    symbol,
                    PERIOD,
                    normalized
                )

                if ok:
                    saved += 1
                else:
                    skipped += 1

            except Exception:
                skipped += 1
                log.exception(
                    "Candle save error: %s",
                    symbol
                )

        log.info(
            "%s | received=%s saved=%s skipped=%s",
            symbol,
            len(candles),
            saved,
            skipped
        )

        return saved

    # --------------------------------------------------
    # POLL ALL SYMBOLS
    # --------------------------------------------------

    def poll_once(self):

        success = 0
        failed = 0
        total_saved = 0

        for symbol in self.assets:

            if self._stop_event.is_set():
                break

            try:
                saved = self.fetch_symbol(symbol)

                success += 1
                total_saved += saved

            except FeedHTTPError as exc:

                failed += 1

                log.error(
                    "%s API error: %s",
                    symbol,
                    exc
                )

                if exc.status == 429:
                    self._handle_rate_limit(
                        exc.message
                    )
                    break

                if exc.status == 401:
                    self._set_status(
                        "AUTH_ERROR",
                        "API key invalid or revoked."
                    )
                    break

                if exc.status == 403:
                    self._set_status(
                        "PLAN_ERROR",
                        str(exc)
                    )

            except Exception as exc:

                failed += 1

                log.exception(
                    "Feed error for %s",
                    symbol
                )

                self.last_error = str(exc)

            # Small spacing between requests
            self._wait(2)

        self.success_count = success
        self.failed_count = failed
        self.saved_count += total_saved

        if self.connection == "RATE_LIMITED":
            return

        if self.connection in (
            "AUTH_ERROR",
            "PLAN_ERROR"
        ):
            return

        if success > 0:

            self.last_success = int(time.time())

            if failed:
                self._set_status(
                    "PARTIAL",
                    f"{success} pairs successful; "
                    f"{failed} pairs failed."
                )
            else:
                self._set_status(
                    "CONNECTED",
                    ""
                )

        else:
            self._set_status(
                "ERROR",
                self.last_error or "No pair returned data."
            )

    # --------------------------------------------------
    # BACKGROUND LOOP
    # --------------------------------------------------

    def _loop(self):

        log.info(
            "OTCFeed started. Symbols=%s Poll=%ss",
            self.assets,
            POLL_INTERVAL
        )

        while not self._stop_event.is_set():

            if not self.api_key:
                self._set_status(
                    "AUTH_ERROR",
                    "OTCFEED_API_KEY is missing."
                )

                self._wait(300)
                continue

            if time.time() < self.rate_limited_until:

                remaining = int(
                    self.rate_limited_until - time.time()
                )

                self._set_status(
                    "RATE_LIMITED",
                    f"Waiting {remaining} seconds."
                )

                self._wait(min(remaining, 30))
                continue

            self.poll_once()

            if self._stop_event.is_set():
                break

            if self.connection == "RATE_LIMITED":
                continue

            if self.connection == "AUTH_ERROR":
                self._wait(900)
                continue

            if self.connection == "PLAN_ERROR":
                self._wait(900)
                continue

            self._wait(POLL_INTERVAL)

        log.info("OTCFeed stopped.")

    # --------------------------------------------------
    # START / STOP
    # --------------------------------------------------

    def start(self):

        if self.running:
            log.info("OTCFeed already running.")
            return

        self._stop_event.clear()

        self._thread = threading.Thread(
            target=self._loop,
            name="OTCFeedWorker",
            daemon=True
        )

        self._thread.start()

        log.info("OTCFeed worker started.")

    def stop(self):

        self._stop_event.set()

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=10)

        self._set_status("DISCONNECTED")

        log.info("OTCFeed stopped.")

    def close(self):
        self.stop()