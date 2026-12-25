import os
import time
import math
import logging
import threading
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

log = logging.getLogger("OTCFeed")

BASE_URL = os.getenv(
    "OTCFEED_BASE_URL",
    "https://otcfeed.com"
).rstrip("/")

PERIOD = 60
TIMEFRAME = "1m"

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PLAN = os.getenv("OTCFEED_PLAN", "free").strip().lower()


def get_poll_seconds():
    try:
        requested = int(
            os.getenv("OTCFEED_POLL_SECONDS", "10800")
        )
    except (TypeError, ValueError):
        requested = 10800

    if PLAN == "free":
        return max(10800, requested)

    return max(60, requested)


POLL_SECONDS = get_poll_seconds()


class FeedError(RuntimeError):
    def __init__(self, message, status="ERROR", retry_after=0):
        super().__init__(message)
        self.status = status
        self.retry_after = max(0, int(retry_after or 0))


class MultiFeed:

    def __init__(self, assets=None, periods=None, store=None):

        self.assets = list(assets or SYMBOLS)
        self.periods = list(periods or [PERIOD])
        self.store = store

        self.running = False
        self.thread = None

        self.status = "NOT_STARTED"
        self.last_error = ""
        self.last_request = None
        self.last_update = None
        self.last_saved = 0
        self.retry_after = 0

        self.delayed_minutes = 15
        self.live_ticks = 0

        self.lock = threading.RLock()
        self.session = requests.Session()

        self.keys = self._load_keys()
        self.active_key_index = 0

        self.key_states = {
            f"key_{i+1}": "READY"
            for i in range(len(self.keys))
        }

        self.symbol_results = {}

    @staticmethod
    def _load_keys():

        values = []

        # Read numbered keys.
        for i in range(1, 5):

            key = os.getenv(
                f"OTCFEED_API_KEY_{i}", ""
            ).strip()

            if key and key not in values:
                values.append(key)

        # Read legacy key.
        legacy = os.getenv(
            "OTCFEED_API_KEY", ""
        ).strip()

        if legacy and legacy not in values:
            values.append(legacy)

        # Read optional comma-separated keys.
        extra = os.getenv("OTCFEED_API_KEYS", "")

        for key in extra.split(","):

            key = key.strip()

            if key and key not in values:
                values.append(key)

        return values[:4]

    @staticmethod
    def _parse_timestamp(value):

        if value is None:
            raise ValueError("Missing timestamp")

        if isinstance(value, (int, float)):

            timestamp = float(value)

            if timestamp > 10_000_000_000:
                timestamp /= 1000

            return int(timestamp)

        value = str(value).strip()

        try:

            timestamp = float(value)

            if timestamp > 10_000_000_000:
                timestamp /= 1000

            return int(timestamp)

        except ValueError:
            pass

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)

        return int(parsed.timestamp())

    @staticmethod
    def _is_complete(row):

        value = row.get("complete")

        # Explicitly incomplete candles are never saved.
        if value is False or value == 0:
            return False

        if isinstance(value, str):
            return value.strip().lower() not in (
                "false", "0", "no"
            )

        return True

    def _parse_retry_after(self, response):

        raw = response.headers.get("Retry-After", "")

        if raw.isdigit():
            return int(raw)

        if raw:

            try:

                target = parsedate_to_datetime(
                    raw
                ).timestamp()

                return max(
                    0,
                    int(target - time.time())
                )

            except Exception:
                pass

        return 1800

    def _request(self, symbol):

        if not self.keys:

            raise FeedError(
                "No OTCFeed API key configured.",
                "AUTH_ERROR"
            )

        # Try configured keys only after an authentication
        # failure. Never rotate keys to bypass rate limits.
        order = list(range(
            self.active_key_index,
            len(self.keys)
        ))

        order += list(range(
            0,
            self.active_key_index
        ))

        errors = []

        for index in order:

            key = self.keys[index]

            try:

                response = self.session.get(
                    BASE_URL + "/v1/candles",

                    params={
                        "symbol": symbol,
                        "tf": TIMEFRAME,
                        "limit": 200,
                    },

                    headers={
                        "Authorization": "Bearer " + key,
                        "Accept": "application/json",
                    },

                    timeout=(8, 20)
                )

            except requests.RequestException as exc:

                raise FeedError(
                    f"Network error: {exc}",
                    "NETWORK_ERROR"
                )

            with self.lock:
                self.last_request = int(time.time())

            try:
                data = response.json()
            except ValueError:
                data = {}

            if response.status_code == 401:

                self.key_states[
                    f"key_{index+1}"
                ] = "INVALID_401"

                errors.append(
                    f"Key {index+1} unauthorized"
                )

                continue

            if response.status_code == 429:

                wait = self._parse_retry_after(
                    response
                )

                message = (
                    data.get("error", "Rate limit reached")
                    if isinstance(data, dict)
                    else "Rate limit reached"
                )

                raise FeedError(
                    f"OTCFeed rate limit: {message}",
                    "RATE_LIMITED",
                    wait
                )

            if response.status_code == 403:

                self.key_states[
                    f"key_{index+1}"
                ] = "PLAN_FORBIDDEN"

                raise FeedError(
                    "Free plan does not allow this API request.",
                    "PLAN_ERROR"
                )

            if response.status_code == 404:

                raise FeedError(
                    "OTCFeed endpoint not found.",
                    "ENDPOINT_ERROR"
                )

            if not response.ok:

                raise FeedError(
                    f"HTTP {response.status_code}: "
                    f"{response.text[:180]}",
                    "HTTP_ERROR"
                )

            if not isinstance(data, dict):

                raise FeedError(
                    "Invalid JSON response.",
                    "DATA_ERROR"
                )

            if data.get("ok") is not True:

                raise FeedError(
                    str(data.get("error", "Unsuccessful response")),
                    "DATA_ERROR"
                )

            rows = data.get("candles")

            if not isinstance(rows, list):

                raise FeedError(
                    "Missing candles list in API response.",
                    "DATA_ERROR"
                )

            self.active_key_index = index

            self.key_states[
                f"key_{index+1}"
            ] = "ACTIVE"

            return rows

        raise FeedError(
            "All configured API keys returned 401. "
            + "; ".join(errors),
            "AUTH_ERROR"
        )

    def _save_candle(
        self,
        symbol,
        timestamp,
        open_price,
        high_price,
        low_price,
        close_price,
        volume
    ):

        if self.store is None:
            raise FeedError(
                "CandleStore is not configured.",
                "STORE_ERROR"
            )

        # Preferred CandleStore interface.
        try:

            return self.store.add_candle(
                symbol=symbol,
                timestamp=timestamp,
                open=open_price,
                high=high_price,
                low=low_price,
                close=close_price,
                volume=volume,
                period=PERIOD,
                complete=True
            )

        except TypeError:
            pass

        # Compatibility with older CandleStore versions.
        candle = [
            timestamp,
            open_price,
            close_price,
            high_price,
            low_price
        ]

        try:

            return self.store.save_candle(
                symbol,
                PERIOD,
                candle
            )

        except AttributeError:
            pass

        except TypeError:
            pass

        try:

            return self.store.add_candle(
                symbol,
                PERIOD,
                candle
            )

        except TypeError as exc:

            raise FeedError(
                "CandleStore method signature mismatch. "
                "Check candle_store.py.",
                "STORE_ERROR"
            ) from exc

    def fetch(self, symbol):

        rows = self._request(symbol)

        saved = 0
        skipped = 0

        now = int(time.time())

        for row in rows:

            if not isinstance(row, dict):
                skipped += 1
                continue

            if not self._is_complete(row):
                skipped += 1
                continue

            try:

                timestamp = self._parse_timestamp(
                    row.get("time", row.get("timestamp"))
                )

                if timestamp <= 0:
                    skipped += 1
                    continue

                if timestamp > now + 60:
                    skipped += 1
                    continue

                open_price = float(row["open"])
                high_price = float(row["high"])
                low_price = float(row["low"])
                close_price = float(row["close"])

                volume = float(
                    row.get("volume", 0) or 0
                )

                values = [
                    open_price,
                    high_price,
                    low_price,
                    close_price,
                    volume
                ]

                if not all(
                    math.isfinite(x) for x in values
                ):
                    skipped += 1
                    continue

                if min(
                    open_price,
                    high_price,
                    low_price,
                    close_price
                ) <= 0:
                    skipped += 1
                    continue

                if high_price < max(
                    open_price,
                    close_price,
                    low_price
                ):
                    skipped += 1
                    continue

                if low_price > min(
                    open_price,
                    close_price,
                    high_price
                ):
                    skipped += 1
                    continue

                result = self._save_candle(
                    symbol,
                    timestamp,
                    open_price,
                    high_price,
                    low_price,
                    close_price,
                    volume
                )

                if result is not False:
                    saved += 1
                else:
                    skipped += 1

            except (
                KeyError,
                TypeError,
                ValueError,
                OverflowError
            ):

                skipped += 1

                log.warning(
                    "Invalid candle skipped: %s",
                    symbol
                )

        with self.lock:

            self.symbol_results[symbol] = {
                "received": len(rows),
                "saved": saved,
                "skipped": skipped,
                "time": int(time.time())
            }

        log.info(
            "Fetch %s: received=%d saved=%d skipped=%d",
            symbol,
            len(rows),
            saved,
            skipped
        )

        return saved

    def scan_once(self):

        total = 0
        errors = []
        final_status = "DELAYED_15M"

        for symbol in self.assets:

            try:

                total += self.fetch(symbol)

            except FeedError as exc:

                errors.append(
                    f"{symbol}: {exc}"
                )

                final_status = exc.status

                log.error(
                    "Feed failed: %s: %s",
                    symbol,
                    exc
                )

                if exc.status in (
                    "AUTH_ERROR",
                    "PLAN_ERROR",
                    "RATE_LIMITED",
                    "ENDPOINT_ERROR"
                ):

                    with self.lock:
                        self.retry_after = exc.retry_after

                    break

            except Exception as exc:

                errors.append(
                    f"{symbol}: {exc}"
                )

                final_status = "ERROR"

                log.exception(
                    "Unexpected error: %s",
                    symbol
                )

        with self.lock:

            self.last_saved = total
            self.last_update = int(time.time())

            # Free API data is delayed, never call it live.
            self.live_ticks = 0

            if errors:

                self.last_error = " | ".join(errors)
                self.status = final_status

            else:

                self.last_error = ""
                self.status = "DELAYED_15M"
                self.retry_after = 0

        return total

    def _worker(self):

        while self.running:

            try:
                self.scan_once()

            except Exception as exc:

                log.exception("Worker cycle failed")

                with self.lock:

                    self.status = "ERROR"
                    self.last_error = str(exc)

            with self.lock:

                wait_seconds = max(
                    POLL_SECONDS,
                    self.retry_after
                )

            log.info(
                "Next OTCFeed scan in %d seconds",
                wait_seconds
            )

            for _ in range(wait_seconds):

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

        log.info(
            "OTCFeed started: symbols=%d plan=%s poll=%d",
            len(self.assets),
            PLAN,
            POLL_SECONDS
        )

    def stop(self):

        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=3)

        self.session.close()

    def get_status(self):
        return self.state()

    def state(self):

        with self.lock:

            configured = len(self.keys)

            return {
                "status": self.status,
                "last_error": self.last_error,
                "last_request": self.last_request,
                "last_update": self.last_update,
                "last_saved": self.last_saved,
                "poll_seconds": POLL_SECONDS,
                "delayed_minutes": self.delayed_minutes,
                "live_ticks": 0,
                "keys_configured": configured,
                "active_key": (
                    f"key_{self.active_key_index + 1}"
                    if configured else None
                ),
                "key_states": dict(self.key_states),
                "retry_after": self.retry_after,
                "symbol_results": dict(self.symbol_results),
                "data_mode": "DELAYED_15M",
                "live_stream_available": False
            }
