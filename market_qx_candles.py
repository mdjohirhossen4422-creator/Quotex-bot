import os
import time
import math
import logging
import threading
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime

import requests

log = logging.getLogger("MultiFeed")

OTCFEED_URL = os.getenv(
    "OTCFEED_BASE_URL", "https://otcfeed.com"
).rstrip("/")

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PERIOD = 60
TIMEFRAME = "1m"
PLAN = os.getenv("OTCFEED_PLAN", "free").lower()


def get_poll_seconds():
    try:
        value = int(os.getenv("OTCFEED_POLL_SECONDS", "10800"))
    except ValueError:
        value = 10800

    return max(10800, value) if PLAN == "free" else max(60, value)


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
        self.lock = threading.RLock()

        self.status = "NOT_STARTED"
        self.last_error = ""
        self.last_request = None
        self.last_update = None
        self.last_saved = 0
        self.retry_after = 0

        self.live_ticks = 0
        self.live_stream_available = False
        self.delayed_minutes = 15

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

        self.otcharts_status = "DISABLED"
        self.otcharts_error = ""
        self.otcharts_http_status = None
        self.otcharts_symbols = []

    @staticmethod
    def _load_keys():
        values = []

        for i in range(1, 5):
            key = os.getenv(f"OTCFEED_API_KEY_{i}", "").strip()
            if key and key not in values:
                values.append(key)

        key = os.getenv("OTCFEED_API_KEY", "").strip()
        if key and key not in values:
            values.append(key)

        extra = os.getenv("OTCFEED_API_KEYS", "")
        for key in extra.split(","):
            key = key.strip()
            if key and key not in values:
                values.append(key)

        return values[:4]

    @staticmethod
    def _timestamp(value):
        if value is None:
            raise ValueError("Missing candle timestamp")

        if isinstance(value, (int, float)):
            value = float(value)
            if value > 10_000_000_000:
                value /= 1000
            return int(value)

        value = str(value).strip()

        try:
            number = float(value)
            if number > 10_000_000_000:
                number /= 1000
            return int(number)
        except ValueError:
            pass

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)

        return int(parsed.timestamp())

    @staticmethod
    def _complete(row):
        value = row.get("complete", True)

        if isinstance(value, str):
            return value.strip().lower() not in (
                "false", "0", "no"
            )

        return value is not False and value != 0

    def _retry_seconds(self, response):
        body = (response.text or "").lower()
        raw = response.headers.get("Retry-After", "")

        if "resets at 00:00 utc" in body:
            now = datetime.now(timezone.utc)
            midnight = (
                now.replace(
                    hour=0, minute=0,
                    second=0, microsecond=0
                ) + timedelta(days=1)
            )
            return max(60, int((midnight - now).total_seconds()))

        if raw.isdigit():
            return max(1, int(raw))

        if raw:
            try:
                target = parsedate_to_datetime(raw).timestamp()
                return max(1, int(target - time.time()))
            except Exception:
                pass

        return 1800

    def _request(self, symbol):
        if not self.keys:
            raise FeedError(
                "OTCFEED_API_KEY is missing.",
                "AUTH_ERROR"
            )

        order = list(range(self.active_key_index, len(self.keys)))
        order += list(range(0, self.active_key_index))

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
                self.key_states[f"key_{index+1}"] = "INVALID_401"
                errors.append(f"Key {index+1} unauthorized")
                continue

            if response.status_code == 429:
                wait = self._retry_seconds(response)
                message = (
                    data.get("error", "Rate limit reached")
                    if isinstance(data, dict)
                    else response.text[:500]
                )
                raise FeedError(
                    f"OTCFeed rate limit: {message}",
                    "RATE_LIMITED",
                    wait
                )

            if response.status_code == 403:
                raise FeedError(
                    "OTCFeed HTTP 403: " + response.text[:500],
                    "PLAN_ERROR"
                )

            if response.status_code == 404:
                raise FeedError(
                    "OTCFeed HTTP 404: " + response.text[:500],
                    "ENDPOINT_ERROR"
                )

            if not response.ok:
                raise FeedError(
                    f"OTCFeed HTTP {response.status_code}: "
                    + response.text[:500],
                    "HTTP_ERROR"
                )

            if not isinstance(data, dict) or data.get("ok") is not True:
                raise FeedError(
                    str(data.get("error", "Invalid OTCFeed response"))
                    if isinstance(data, dict)
                    else "Invalid OTCFeed JSON",
                    "DATA_ERROR"
                )

            rows = data.get("candles")

            if not isinstance(rows, list):
                raise FeedError(
                    "OTCFeed candles list missing.",
                    "DATA_ERROR"
                )

            self.active_key_index = index
            self.key_states[f"key_{index+1}"] = "ACTIVE"

            return rows

        raise FeedError(
            "All OTCFeed keys returned 401. " + "; ".join(errors),
            "AUTH_ERROR"
        )

    def _save_rows(self, symbol, rows):
        if self.store is None:
            raise FeedError("CandleStore not configured.", "STORE_ERROR")

        saved = 0
        skipped = 0
        now = int(time.time())

        for row in rows:
            if not isinstance(row, dict) or not self._complete(row):
                skipped += 1
                continue

            try:
                timestamp = self._timestamp(
                    row.get("time", row.get("timestamp"))
                )

                o = float(row["open"])
                h = float(row["high"])
                l = float(row["low"])
                c = float(row["close"])
                v = float(row.get("volume", 0) or 0)

                values = (o, h, l, c, v)

                if timestamp <= 0 or timestamp > now + 60:
                    skipped += 1
                    continue

                if not all(math.isfinite(x) for x in values):
                    skipped += 1
                    continue

                if min(o, h, l, c) <= 0:
                    skipped += 1
                    continue

                if h < max(o, l, c) or l > min(o, h, c):
                    skipped += 1
                    continue

                ok = self.store.add_candle(
                    symbol=symbol,
                    timestamp=timestamp,
                    open=o,
                    high=h,
                    low=l,
                    close=c,
                    volume=v,
                    complete=True
                )

                if ok:
                    saved += 1
                else:
                    skipped += 1

            except (KeyError, TypeError, ValueError, OverflowError):
                skipped += 1

        with self.lock:
            self.symbol_results[symbol] = {
                "received": len(rows),
                "saved": saved,
                "skipped": skipped,
                "time": int(time.time())
            }

        return saved

    def fetch(self, symbol):
        rows = self._request(symbol)
        saved = self._save_rows(symbol, rows)

        log.info(
            "OTCFeed %s received=%d saved=%d",
            symbol, len(rows), saved
        )

        return saved

    def scan_once(self):
        total = 0
        errors = []
        final_status = "DELAYED_15M"
        retry = 0

        for symbol in self.assets:
            try:
                total += self.fetch(symbol)

            except FeedError as exc:
                errors.append(f"{symbol}: {exc}")
                final_status = exc.status
                retry = exc.retry_after

                log.error("%s: %s", symbol, exc)

                if exc.status in (
                    "AUTH_ERROR", "PLAN_ERROR",
                    "RATE_LIMITED", "ENDPOINT_ERROR"
                ):
                    break

            except Exception as exc:
                errors.append(f"{symbol}: {exc}")
                final_status = "ERROR"
                log.exception("Fetch failed: %s", symbol)

        with self.lock:
            self.last_saved = total
            self.last_update = int(time.time())
            self.live_ticks = 0
            self.retry_after = retry

            if errors:
                self.last_error = " | ".join(errors)
                self.status = final_status
            else:
                self.last_error = ""
                self.status = "DELAYED_15M"

        return total

    def _worker(self):
        while self.running:
            try:
                self.scan_once()
            except Exception as exc:
                log.exception("Feed worker failed")
                with self.lock:
                    self.status = "ERROR"
                    self.last_error = str(exc)

            with self.lock:
                wait = max(POLL_SECONDS, self.retry_after)

            log.info("Next feed scan in %d seconds", wait)

            for _ in range(wait):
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
            name="multi-feed-worker"
        )
        self.thread.start()

        log.info(
            "MultiFeed started: symbols=%d plan=%s poll=%d",
            len(self.assets), PLAN, POLL_SECONDS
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
                "keys_configured": len(self.keys),
                "active_key": (
                    f"key_{self.active_key_index + 1}"
                    if self.keys else None
                ),
                "key_states": dict(self.key_states),
                "retry_after": self.retry_after,
                "symbol_results": dict(self.symbol_results),
                "otcharts_status": self.otcharts_status,
                "otcharts_error": self.otcharts_error,
                "otcharts_http_status": self.otcharts_http_status,
                "otcharts_symbols": [],
                "data_mode": "OTCFEED_REST"
            }
