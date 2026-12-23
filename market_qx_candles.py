import os
import time
import math
import logging
import threading
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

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


def get_poll_seconds():
    try:
        requested = int(os.getenv("OTCFEED_POLL_SECONDS", "10800"))
    except (TypeError, ValueError):
        requested = 10800

    plan = os.getenv("OTCFEED_PLAN", "free").strip().lower()

    if plan == "free":
        return max(10800, requested)

    return max(60, requested)


PLAN = os.getenv("OTCFEED_PLAN", "free").strip().lower()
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

        self.lock = threading.RLock()
        self.session = requests.Session()

        self.keys = self._load_keys()
        self.active_key_index = 0

        self.key_states = {
            f"key_{i+1}": (
                "READY" if key else "NOT_CONFIGURED"
            )
            for i, key in enumerate(self.keys)
        }

        self.symbol_results = {}

    @staticmethod
    def _load_keys():
        values = []

        for i in range(1, 5):
            value = os.getenv(
                f"OTCFEED_API_KEY_{i}", ""
            ).strip()

            if value and value not in values:
                values.append(value)

        legacy = os.getenv("OTCFEED_API_KEY", "").strip()

        if legacy and legacy not in values:
            values.append(legacy)

        extra = os.getenv("OTCFEED_API_KEYS", "")

        for value in extra.split(","):
            value = value.strip()

            if value and value not in values:
                values.append(value)

        return values[:4]

    def _parse_retry_after(self, response):
        raw = response.headers.get("Retry-After", "")

        if raw.isdigit():
            return int(raw)

        if raw:
            try:
                target = parsedate_to_datetime(raw).timestamp()
                return max(0, int(target - time.time()))
            except Exception:
                pass

        return 1800

    @staticmethod
    def _parse_timestamp(value):
        if value is None:
            raise ValueError("Missing candle timestamp")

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

        return value is True or value == 1 or (
            isinstance(value, str)
            and value.strip().lower() == "true"
        )

    def _request_with_auth(self, symbol):

        if not self.keys:
            raise FeedError(
                "No OTCFeed API key configured. Add "
                "OTCFEED_API_KEY_1 to OTCFEED_API_KEY_4.",
                "AUTH_ERROR"
            )

        order = list(
            range(self.active_key_index, len(self.keys))
        )

        order += list(
            range(0, self.active_key_index)
        )

        auth_errors = []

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
                    timeout=(8, 20),
                )

            except requests.RequestException as exc:
                raise FeedError(
                    f"Network error for {symbol}: {exc}",
                    "NETWORK_ERROR"
                ) from exc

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

                auth_errors.append(
                    f"Key {index+1}: invalid or revoked"
                )

                continue

            if response.status_code == 429:

                wait = self._parse_retry_after(response)

                message = (
                    data.get("error", "Rate limit reached")
                    if isinstance(data, dict)
                    else "Rate limit reached"
                )

                raise FeedError(
                    f"OTCFeed 429: {message}. "
                    f"Waiting {wait} seconds. "
                    "No key rotation for bypassing limits.",
                    "RATE_LIMITED",
                    wait
                )

            if response.status_code == 403:

                self.key_states[
                    f"key_{index+1}"
                ] = "PLAN_FORBIDDEN"

                raise FeedError(
                    "OTCFeed 403: API access is not available "
                    "for this plan or key.",
                    "PLAN_ERROR"
                )

            if response.status_code == 404:
                raise FeedError(
                    f"OTCFeed endpoint not found for {symbol}.",
                    "ENDPOINT_ERROR"
                )

            if not response.ok:

                message = (
                    data.get("error", response.text[:180])
                    if isinstance(data, dict)
                    else response.text[:180]
                )

                raise FeedError(
                    f"OTCFeed HTTP {response.status_code}: "
                    f"{message}",
                    "HTTP_ERROR"
                )

            if not isinstance(data, dict):
                raise FeedError(
                    "Invalid OTCFeed JSON response.",
                    "DATA_ERROR"
                )

            if data.get("ok") is not True:
                raise FeedError(
                    "OTCFeed response unsuccessful: "
                    + str(data.get("error", "unknown error")),
                    "DATA_ERROR"
                )

            rows = data.get("candles")

            if not isinstance(rows, list):
                raise FeedError(
                    "Response does not contain candles list.",
                    "DATA_ERROR"
                )

            self.active_key_index = index

            self.key_states[
                f"key_{index+1}"
            ] = "ACTIVE"

            return rows

        raise FeedError(
            "All configured OTCFeed keys returned 401. "
            + "; ".join(auth_errors),
            "AUTH_ERROR"
        )

    def fetch(self, symbol):

        if self.store is None:
            raise FeedError(
                "CandleStore is not configured.",
                "STORE_ERROR"
            )

        rows = self._request_with_auth(symbol)

        saved = 0
        skipped = 0

        for row in rows:

            if not isinstance(row, dict):
                skipped += 1
                continue

            if not self._is_complete(row):
                skipped += 1
                continue

            try:
                timestamp = self._parse_timestamp(
                    row.get("time")
                )

                if timestamp <= 0:
                    skipped += 1
                    continue

                if timestamp > int(time.time()) + 60:
                    skipped += 1
                    continue

                open_price = float(row["open"])
                high_price = float(row["high"])
                low_price = float(row["low"])
                close_price = float(row["close"])

                volume = float(row.get("volume", 0) or 0)

                prices = [
                    open_price,
                    high_price,
                    low_price,
                    close_price,
                    volume,
                ]

                if not all(math.isfinite(x) for x in prices):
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

                result = self.store.add_candle(
                    symbol=symbol,
                    timestamp=timestamp,
                    open=open_price,
                    high=high_price,
                    low=low_price,
                    close=close_price,
                    volume=volume,
                    complete=True,
                )

                # Some CandleStore implementations return None
                # after a successful insert. Only False means failure.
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
                    "Invalid candle skipped for %s",
                    symbol
                )

        with self.lock:
            self.symbol_results[symbol] = {
                "received": len(rows),
                "saved": saved,
                "skipped": skipped,
                "time": int(time.time()),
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
                    "Candle fetch failed: %s: %s",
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
                    f"{symbol}: unexpected error: {exc}"
                )

                final_status = "ERROR"

                log.exception(
                    "Unexpected feed error for %s",
                    symbol
                )

        with self.lock:

            self.last_saved = total
            self.last_update = int(time.time())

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

            except Exception:

                log.exception(
                    "Feed worker cycle failed"
                )

                with self.lock:
                    self.status = "ERROR"
                    self.last_error = (
                        "Unexpected worker failure; "
                        "check Render logs."
                    )

            with self.lock:
                wait_seconds = max(
                    POLL_SECONDS,
                    self.retry_after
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

    def stop(self):

        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=2)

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
                "keys_configured": configured,
                "active_key": (
                    f"key_{self.active_key_index + 1}"
                    if configured else None
                ),
                "key_states": dict(self.key_states),
                "retry_after": self.retry_after,
                "symbol_results": dict(self.symbol_results),
                "data_mode": (
                    "DELAYED_15M"
                    if PLAN == "free"
                    else "PLAN_DEPENDENT"
                ),
            }