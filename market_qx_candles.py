import os
import time
import math
import logging
import threading
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

log = logging.getLogger("MultiFeed")


# ==================================================
# CONFIGURATION
# ==================================================

OTCFEED_URL = os.getenv(
    "OTCFEED_BASE_URL",
    "https://otcfeed.com"
).rstrip("/")

OTCHARTS_URL = "https://otcharts.com"

OTCHARTS_KEY = (
    os.getenv("OTCHARTS_LIVE_API_KEY", "").strip()
    or os.getenv("OTCHARTS_API_KEY", "").strip()
)

OTCHARTS_VENUE = os.getenv(
    "OTCHARTS_VENUE",
    "quotex"
).strip().lower()

PERIOD = 60
TIMEFRAME = "1m"

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PLAN = os.getenv(
    "OTCFEED_PLAN",
    "free"
).strip().lower()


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


# ==================================================
# FEED ERROR
# ==================================================

class FeedError(RuntimeError):

    def __init__(
        self,
        message,
        status="ERROR",
        retry_after=0
    ):
        super().__init__(message)
        self.status = status
        self.retry_after = max(
            0, int(retry_after or 0)
        )


# ==================================================
# MULTI FEED
# ==================================================

class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None
    ):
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
        self.otcharts_lock = threading.Lock()

        self.session = requests.Session()

        self.session.headers.update({
            "User-Agent": "QX-QUANT-AI/1.0",
            "Accept": "application/json"
        })

        self.keys = self._load_keys()
        self.active_key_index = 0

        self.key_states = {
            f"key_{i+1}": "READY"
            for i in range(len(self.keys))
        }

        self.symbol_results = {}

        self.otcharts_checked = False
        self.otcharts_status = (
            "KEY_READY" if OTCHARTS_KEY
            else "NO_KEY"
        )

        self.otcharts_symbols = []

    # ==================================================
    # LOAD OTCFEED KEYS
    # ==================================================

    @staticmethod
    def _load_keys():

        values = []

        for i in range(1, 5):
            key = os.getenv(
                f"OTCFEED_API_KEY_{i}",
                ""
            ).strip()

            if key and key not in values:
                values.append(key)

        legacy = os.getenv(
            "OTCFEED_API_KEY",
            ""
        ).strip()

        if legacy and legacy not in values:
            values.append(legacy)

        extra = os.getenv(
            "OTCFEED_API_KEYS",
            ""
        )

        for key in extra.split(","):
            key = key.strip()

            if key and key not in values:
                values.append(key)

        return values[:4]

    # ==================================================
    # TIMESTAMP
    # ==================================================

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
            parsed = parsed.replace(
                tzinfo=timezone.utc
            )

        return int(parsed.timestamp())

    @staticmethod
    def _is_complete(row):

        value = row.get("complete")

        if value is False or value == 0:
            return False

        if isinstance(value, str):
            return value.strip().lower() not in (
                "false",
                "0",
                "no"
            )

        return True

    # ==================================================
    # EXISTING CANDLE CHECK
    # ==================================================

    def _existing_candles(self, symbol):

        if self.store is None:
            return 0

        try:
            return int(
                self.store.count(symbol)
            )
        except Exception:
            log.exception(
                "Could not count candles: %s",
                symbol
            )
            return 0

    # ==================================================
    # SAVE CANDLE
    # ==================================================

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

        result = self.store.add_candle(
            symbol=symbol,
            timestamp=timestamp,
            open=open_price,
            high=high_price,
            low=low_price,
            close=close_price,
            volume=volume,
            complete=True
        )

        if result is False:
            raise FeedError(
                f"Failed to save candle: {symbol}",
                "STORE_ERROR"
            )

        return True

    # ==================================================
    # VALIDATE AND SAVE CANDLES
    # ==================================================

    def _save_rows(self, symbol, rows):

        if not isinstance(rows, list):
            raise FeedError(
                "Invalid candle list.",
                "DATA_ERROR"
            )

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
                    row.get(
                        "time",
                        row.get("timestamp")
                    )
                )

                if timestamp <= 0 or timestamp > now + 60:
                    skipped += 1
                    continue

                o = float(row["open"])
                h = float(row["high"])
                l = float(row["low"])
                c = float(row["close"])

                v = float(
                    row.get("volume", 0) or 0
                )

                values = [o, h, l, c, v]

                if not all(
                    math.isfinite(x)
                    for x in values
                ):
                    skipped += 1
                    continue

                if min(o, h, l, c) <= 0:
                    skipped += 1
                    continue

                if h < max(o, l, c):
                    skipped += 1
                    continue

                if l > min(o, h, c):
                    skipped += 1
                    continue

                self._save_candle(
                    symbol,
                    timestamp,
                    o,
                    h,
                    l,
                    c,
                    v
                )

                saved += 1

            except FeedError:
                raise

            except (
                KeyError,
                TypeError,
                ValueError,
                OverflowError
            ):
                skipped += 1

        with self.lock:
            self.symbol_results[symbol] = {
                "received": len(rows),
                "saved": saved,
                "skipped": skipped,
                "time": int(time.time())
            }

        return saved

    # ==================================================
    # OTCHARTS REQUEST
    # ==================================================

    def _otcharts_get(self, path, params=None):

        if not OTCHARTS_KEY:
            raise FeedError(
                "OTCHARTS_LIVE_API_KEY is missing.",
                "AUTH_ERROR"
            )

        try:
            response = self.session.get(
                OTCHARTS_URL + path,
                params=params or {},
                headers={
                    "Authorization": (
                        "Bearer " + OTCHARTS_KEY
                    ),
                    "Accept": "application/json"
                },
                timeout=(10, 30)
            )

        except requests.RequestException as exc:
            raise FeedError(
                f"OTCharts network error: {exc}",
                "NETWORK_ERROR"
            )

        with self.lock:
            self.last_request = int(time.time())

        try:
            data = response.json()
        except ValueError:
            data = {}

        if response.status_code == 401:
            raise FeedError(
                "OTCharts API key invalid or account unconfirmed.",
                "AUTH_ERROR"
            )

        if response.status_code == 402:
            raise FeedError(
                "OTCharts account plan error.",
                "PLAN_ERROR"
            )

        if response.status_code == 403:
            detail = (
                data.get("error", data)
                if isinstance(data, dict)
                else response.text[:500]
            )

            raise FeedError(
                f"OTCharts access forbidden: {detail}",
                "PLAN_ERROR"
            )

        if response.status_code == 404:
            detail = (
                data.get("error", data)
                if isinstance(data, dict)
                else response.text[:500]
            )

            raise FeedError(
                f"OTCharts symbol or endpoint not found: {detail}",
                "SYMBOL_ERROR"
            )

        if response.status_code == 429:
            detail = (
                data.get("error", data)
                if isinstance(data, dict)
                else response.text[:500]
            )

            raise FeedError(
                f"OTCharts quota reached: {detail}",
                "RATE_LIMITED",
                3600
            )

        if not response.ok:
            body = (response.text or "")[:500]

            log.error(
                "OTCharts HTTP %s: %s",
                response.status_code,
                body
            )

            raise FeedError(
                f"OTCharts HTTP {response.status_code}: {body}",
                "HTTP_ERROR"
            )

        if not isinstance(data, dict):
            raise FeedError(
                "Invalid OTCharts JSON response.",
                "DATA_ERROR"
            )

        return data

    # ==================================================
    # OTCHARTS ONE-TIME CANDLE DOWNLOAD
    # ==================================================

    def _otcharts_bootstrap(self):

        if not OTCHARTS_KEY:
            self.otcharts_status = "NO_KEY"
            return 0

        if self.otcharts_checked:
            return 0

        with self.otcharts_lock:

            if self.otcharts_checked:
                return 0

            total = 0

            try:

                # Skip symbols which already have candles.
                missing = [
                    symbol
                    for symbol in self.assets
                    if self._existing_candles(symbol) == 0
                ]

                if not missing:
                    self.otcharts_status = (
                        "EXISTING_CANDLES"
                    )

                    self.otcharts_checked = True
                    return 0

                # One catalogue request.
                catalog = self._otcharts_get(
                    "/v1/symbols",
                    {
                        "venue": OTCHARTS_VENUE
                    }
                )

                entries = catalog.get(
                    "symbols",
                    []
                )

                if not isinstance(entries, list):
                    raise FeedError(
                        "OTCharts symbol catalogue invalid.",
                        "DATA_ERROR"
                    )

                available = set()

                for item in entries:
                    if isinstance(item, dict):
                        symbol = item.get("symbol")

                        if symbol:
                            available.add(symbol)

                self.otcharts_symbols = sorted(
                    available
                )

                log.info(
                    "OTCharts catalogue loaded: %d symbols",
                    len(available)
                )

                # Fetch only configured symbols
                # which are present in the catalogue.
                for symbol in missing:

                    if symbol not in available:
                        log.warning(
                            "OTCharts symbol not listed: %s",
                            symbol
                        )
                        continue

                    try:
                        data = self._otcharts_get(
                            "/v1/candles",
                            {
                                "venue": OTCHARTS_VENUE,
                                "symbol": symbol,
                                "tf": 60,
                                "limit": 200
                            }
                        )

                        rows = data.get(
                            "candles",
                            []
                        )

                        if not isinstance(rows, list):
                            raise FeedError(
                                "OTCharts candles field invalid.",
                                "DATA_ERROR"
                            )

                        saved = self._save_rows(
                            symbol,
                            rows
                        )

                        total += saved

                        log.info(
                            "OTCharts %s: received=%d saved=%d",
                            symbol,
                            len(rows),
                            saved
                        )

                    except FeedError as exc:

                        log.warning(
                            "OTCharts %s failed: %s",
                            symbol,
                            exc
                        )

                        self.otcharts_status = exc.status

                        if exc.status in (
                            "AUTH_ERROR",
                            "PLAN_ERROR",
                            "RATE_LIMITED",
                            "HTTP_ERROR",
                            "NETWORK_ERROR"
                        ):
                            break

                if total > 0:
                    self.otcharts_status = (
                        "CANDLES_LOADED"
                    )

                elif self.otcharts_status in (
                    "KEY_READY",
                    "CANDLES_LOADED"
                ):
                    self.otcharts_status = (
                        "NO_MATCHING_DATA"
                    )

            except FeedError as exc:

                self.otcharts_status = exc.status

                log.error(
                    "OTCharts bootstrap failed: %s",
                    exc
                )

            except Exception as exc:

                self.otcharts_status = "ERROR"

                log.exception(
                    "OTCharts unexpected error: %s",
                    exc
                )

            finally:
                # Do not repeatedly spend free API quota.
                self.otcharts_checked = True

            return total

    # ==================================================
    # OTCFEED RETRY-AFTER
    # ==================================================

    def _parse_retry_after(self, response):

        raw = response.headers.get(
            "Retry-After",
            ""
        )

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

    # ==================================================
    # OTCFEED REQUEST
    # ==================================================

    def _request(self, symbol):

        if not self.keys:
            raise FeedError(
                "No OTCFeed API key configured.",
                "AUTH_ERROR"
            )

        order = list(
            range(
                self.active_key_index,
                len(self.keys)
            )
        )

        order += list(
            range(
                0,
                self.active_key_index
            )
        )

        errors = []

        for index in order:

            key = self.keys[index]

            try:
                response = self.session.get(
                    OTCFEED_URL + "/v1/candles",
                    params={
                        "symbol": symbol,
                        "tf": TIMEFRAME,
                        "limit": 200
                    },
                    headers={
                        "Authorization": "Bearer " + key,
                        "Accept": "application/json"
                    },
                    timeout=(8, 20)
                )

            except requests.RequestException as exc:
                raise FeedError(
                    f"OTCFeed network error: {exc}",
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
                    data.get(
                        "error",
                        "Rate limit reached"
                    )
                    if isinstance(data, dict)
                    else "Rate limit reached"
                )

                # Do not rotate keys to bypass quota.
                raise FeedError(
                    f"OTCFeed rate limit: {message}",
                    "RATE_LIMITED",
                    wait
                )

            if response.status_code == 403:
                raise FeedError(
                    "OTCFeed plan forbidden.",
                    "PLAN_ERROR"
                )

            if response.status_code == 404:
                raise FeedError(
                    "OTCFeed endpoint not found.",
                    "ENDPOINT_ERROR"
                )

            if not response.ok:
                raise FeedError(
                    f"OTCFeed HTTP {response.status_code}: "
                    f"{response.text[:300]}",
                    "HTTP_ERROR"
                )

            if not isinstance(data, dict):
                raise FeedError(
                    "Invalid OTCFeed JSON.",
                    "DATA_ERROR"
                )

            if data.get("ok") is not True:
                raise FeedError(
                    str(
                        data.get(
                            "error",
                            "Unsuccessful response"
                        )
                    ),
                    "DATA_ERROR"
                )

            rows = data.get("candles")

            if not isinstance(rows, list):
                raise FeedError(
                    "Missing OTCFeed candles list.",
                    "DATA_ERROR"
                )

            self.active_key_index = index

            self.key_states[
                f"key_{index+1}"
            ] = "ACTIVE"

            return rows

        raise FeedError(
            "All OTCFeed keys returned 401. "
            + "; ".join(errors),
            "AUTH_ERROR"
        )

    # ==================================================
    # OTCFEED FETCH
    # ==================================================

    def fetch(self, symbol):

        rows = self._request(symbol)

        saved = self._save_rows(
            symbol,
            rows
        )

        log.info(
            "OTCFeed %s: received=%d saved=%d",
            symbol,
            len(rows),
            saved
        )

        return saved

    # ==================================================
    # SCAN ONCE
    # ==================================================

    def scan_once(self):

        total = 0
        errors = []
        final_status = "DELAYED_15M"

        # OTCharts REST candles:
        # one-time download, no live stream.
        try:
            total += self._otcharts_bootstrap()

        except Exception as exc:

            log.exception(
                "OTCharts bootstrap error"
            )

            errors.append(
                f"OTCharts: {exc}"
            )

        # OTCFeed requests.
        for symbol in self.assets:

            try:
                total += self.fetch(symbol)

            except FeedError as exc:

                errors.append(
                    f"{symbol}: {exc}"
                )

                final_status = exc.status

                log.error(
                    "OTCFeed failed: %s: %s",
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
                        self.retry_after = (
                            exc.retry_after
                        )

                    break

            except Exception as exc:

                errors.append(
                    f"{symbol}: {exc}"
                )

                final_status = "ERROR"

                log.exception(
                    "Unexpected fetch error: %s",
                    symbol
                )

        with self.lock:

            self.last_saved = total
            self.last_update = int(time.time())

            # Free OTCharts key has no live stream.
            self.live_ticks = 0

            if errors:
                self.last_error = " | ".join(errors)
                self.status = final_status

            else:
                self.last_error = ""
                self.status = "DELAYED_15M"
                self.retry_after = 0

        return total

    # ==================================================
    # BACKGROUND WORKER
    # ==================================================

    def _worker(self):

        while self.running:

            try:
                self.scan_once()

            except Exception as exc:

                log.exception(
                    "Worker cycle failed"
                )

                with self.lock:
                    self.status = "ERROR"
                    self.last_error = str(exc)

            with self.lock:
                wait_seconds = max(
                    POLL_SECONDS,
                    self.retry_after
                )

            log.info(
                "Next scan in %d seconds",
                wait_seconds
            )

            for _ in range(wait_seconds):

                if not self.running:
                    break

                time.sleep(1)

    # ==================================================
    # START
    # ==================================================

    def start(self):

        if self.running:
            return

        self.running = True

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="multi-feed-worker"
        )

        self.thread.start()

        log.info(
            "MultiFeed started: symbols=%d "
            "OTCFeed plan=%s poll=%d "
            "OTCharts venue=%s key=%s",
            len(self.assets),
            PLAN,
            POLL_SECONDS,
            OTCHARTS_VENUE,
            bool(OTCHARTS_KEY)
        )

    # ==================================================
    # STOP
    # ==================================================

    def stop(self):

        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=3)

        self.session.close()

    # ==================================================
    # STATUS
    # ==================================================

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
                "live_stream_available": False,

                "keys_configured": configured,

                "active_key": (
                    f"key_{self.active_key_index + 1}"
                    if configured else None
                ),

                "key_states": dict(
                    self.key_states
                ),

                "retry_after": self.retry_after,

                "symbol_results": dict(
                    self.symbol_results
                ),

                "otcharts_status": (
                    self.otcharts_status
                ),

                "otcharts_venue": (
                    OTCHARTS_VENUE
                ),

                "otcharts_key_configured": bool(
                    OTCHARTS_KEY
                ),

                "otcharts_checked": (
                    self.otcharts_checked
                ),

                "otcharts_symbols": list(
                    self.otcharts_symbols
                ),

                "data_mode": (
                    "DELAYED_OR_REST_CANDLES"
                )
            }
