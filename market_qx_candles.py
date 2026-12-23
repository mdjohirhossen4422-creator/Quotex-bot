#!/usr/bin/env python3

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

POLL_INTERVAL = max(
    300,
    int(os.getenv("OTCFEED_POLL_SECONDS", "420"))
)

REQUEST_TIMEOUT = 25
RATE_LIMIT_COOLDOWN = 120


class FeedHTTPError(Exception):
    def __init__(self, status, message):
        self.status = status
        self.message = str(message)
        super().__init__(f"HTTP {status}: {message}")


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
        self.assets = list(assets or SYMBOLS)
        self.periods = list(periods or [PERIOD])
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

        self.active_symbol = self.assets[0] if self.assets else None
        self.symbol_index = 0

        self.unavailable = set()
        self.empty_attempts = {}

        self._stop_event = threading.Event()
        self._thread = None
        self._lock = threading.RLock()

        self.rate_limited_until = 0

    @property
    def status(self):
        return self.connection

    @property
    def tick_count(self):
        # REST provider does not supply live ticks.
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

    def _seconds_until_utc_reset(self):
        now = datetime.now(timezone.utc)
        tomorrow = now.date() + timedelta(days=1)

        reset = datetime(
            tomorrow.year,
            tomorrow.month,
            tomorrow.day,
            0, 0, 5,
            tzinfo=timezone.utc
        )

        return max(
            60,
            int((reset - now).total_seconds())
        )

    def _handle_rate_limit(self, message):
        text = str(message).lower()

        daily_words = (
            "daily",
            "per day",
            "2000",
            "today",
            "daily limit"
        )

        if any(word in text for word in daily_words):
            wait_seconds = self._seconds_until_utc_reset()

            self.rate_limited_until = (
                time.time() + wait_seconds
            )

            self._set_status(
                "RATE_LIMITED",
                "Daily API limit reached. Waiting for UTC reset."
            )

        else:
            self.rate_limited_until = (
                time.time() + RATE_LIMIT_COOLDOWN
            )

            self._set_status(
                "RATE_LIMITED",
                "API rate limit reached."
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

    def _request(self, path, params=None):

        if not self.api_key:
            raise FeedHTTPError(
                401,
                "OTCFEED_API_KEY is missing in Render Environment."
            )

        query = urllib.parse.urlencode(params or {})

        url = BASE_URL + path

        if query:
            url += "?" + query

        request = urllib.request.Request(
            url,
            headers={
                "Authorization": "Bearer " + self.api_key,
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
                        data.get("error", "API returned ok=false")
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
                    message = error_data.get("error", body)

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

    def _advance_symbol(self, reason):

        if not self.assets:
            return

        old_symbol = self.active_symbol

        with self._lock:
            self.unavailable.add(old_symbol)

            for offset in range(1, len(self.assets) + 1):

                index = (
                    self.symbol_index + offset
                ) % len(self.assets)

                candidate = self.assets[index]

                if candidate not in self.unavailable:
                    self.symbol_index = index
                    self.active_symbol = candidate

                    log.warning(
                        "Pair changed: %s -> %s | %s",
                        old_symbol,
                        candidate,
                        reason
                    )

                    return

            # All pairs marked unavailable:
            # restart checking from priority pair.
            self.unavailable.clear()
            self.symbol_index = 0
            self.active_symbol = self.assets[0]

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

        if not candles:
            attempts = self.empty_attempts.get(symbol, 0) + 1
            self.empty_attempts[symbol] = attempts

            if attempts >= 3:
                self._advance_symbol(
                    "Repeated empty candle responses"
                )

            log.warning(
                "%s returned empty candles. Attempts=%s",
                symbol,
                attempts
            )

            return 0

        self.empty_attempts[symbol] = 0

        saved = 0
        skipped = 0

        for candle in candles:

            if not isinstance(candle, dict):
                skipped += 1
                continue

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

    def poll_once(self):

        if not self.active_symbol:
            self._set_status(
                "ERROR",
                "No configured OTC symbols."
            )
            return

        symbol = self.active_symbol

        try:
            saved = self.fetch_symbol(symbol)

            self.success_count += 1
            self.saved_count += saved
            self.failed_count = 0
            self.last_success = int(time.time())

            if self.connection not in (
                "RATE_LIMITED",
                "AUTH_ERROR",
                "PLAN_ERROR"
            ):
                self._set_status(
                    "CONNECTED",
                    ""
                )

        except FeedHTTPError as exc:

            self.failed_count += 1

            log.error(
                "%s API error: %s",
                symbol,
                exc
            )

            if exc.status == 429:
                self._handle_rate_limit(exc.message)
                return

            if exc.status == 401:
                self._set_status(
                    "AUTH_ERROR",
                    "API key invalid or revoked."
                )
                return

            if exc.status == 403:
                self._set_status(
                    "PLAN_ERROR",
                    str(exc)
                )
                return

            # Only an explicit unknown-symbol response
            # counts as evidence to try another pair.
            message = exc.message.lower()

            if (
                "unknown symbol" in message
                or "invalid symbol" in message
                or "symbol not found" in message
            ):
                self._advance_symbol(
                    "Provider rejected symbol"
                )

            self._set_status(
                "ERROR",
                str(exc)
            )

        except Exception as exc:

            self.failed_count += 1

            self.last_error = str(exc)

            log.exception(
                "Feed error for %s",
                symbol
            )

            self._set_status(
                "ERROR",
                str(exc)
            )

    def _loop(self):

        log.info(
            "OTCFeed started. Priority=%s Poll=%ss",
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

            if self.connection in (
                "RATE_LIMITED",
                "AUTH_ERROR",
                "PLAN_ERROR"
            ):
                self._wait(30)
                continue

            self._wait(POLL_INTERVAL)

        log.info("OTCFeed stopped.")

    def start(self):

        if self.running:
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

    def close(self):
        self.stop()