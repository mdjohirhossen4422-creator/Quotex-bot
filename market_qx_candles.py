import os
import time
import json
import math
import logging
import threading
import urllib.request
import urllib.parse
import urllib.error

from datetime import datetime, timezone, timedelta

from candle_store import CandleStore

log = logging.getLogger("MultiFeed")

BASE_URL = "https://otcfeed.com/v1/candles"

PUBLIC_SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

ALL_SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

# 3 requests per cycle.
# 5400 seconds = approximately 48 requests/day.
POLL_SECONDS = max(
    5400,
    int(os.getenv("OTCFEED_POLL_SECONDS", "5400"))
)

MAX_AGE = 180


class MultiFeed:

    def __init__(self, assets=None, periods=None, store=None):
        self.assets = list(assets or ALL_SYMBOLS)
        self.store = store or CandleStore()

        self.running = False
        self.thread = None
        self.lock = threading.RLock()
        self.stop_event = threading.Event()

        self.status = "WAIT"
        self.last_error = None
        self.last_update = None
        self.last_request = None
        self.last_saved = 0

        self.blocked_until = 0
        self.next_scan_at = 0
        self.last_cycle = None
        self.request_count = 0
        self.total_requests = 0

        self.symbol_results = {
            s: {
                "status": "WAIT",
                "received": 0,
                "saved": 0,
                "candles": [],
                "last_price": None,
                "last_time": None,
                "age_seconds": None,
                "reason": "Waiting for public feed"
            }
            for s in self.assets
        }

    def _utc_midnight(self):
        now = datetime.now(timezone.utc)

        tomorrow = (
            now.replace(
                hour=0,
                minute=0,
                second=0,
                microsecond=0
            ) + timedelta(days=1)
        )

        return tomorrow.timestamp()

    def _handle_http_error(self, error):
        message = ""

        try:
            message = error.read().decode(
                "utf-8", errors="replace"
            )
        except Exception:
            pass

        retry = POLL_SECONDS

        if error.code == 429:
            lower = message.lower()

            if (
                "daily limit" in lower
                or "requests a day" in lower
                or "resets at 00:00 utc" in lower
            ):
                retry = max(
                    60,
                    int(self._utc_midnight() - time.time())
                )

            else:
                try:
                    data = json.loads(message)

                    retry = int(
                        data.get("retry_after")
                        or data.get("retryAfter")
                        or POLL_SECONDS
                    )
                except Exception:
                    retry = POLL_SECONDS

            self.blocked_until = max(
                self.blocked_until,
                time.time() + retry
            )

            self.status = "RATE_LIMITED"

            return (
                "OTCFeed rate limit reached. "
                f"Retry in {retry} seconds"
            )

        return f"HTTP {error.code}: {message[:200]}"

    def fetch(self, symbol):

        if symbol not in PUBLIC_SYMBOLS:
            raise RuntimeError(
                "No verified keyless data for " + symbol
            )

        if time.time() < self.blocked_until:
            raise RuntimeError(
                "Feed temporarily blocked by API limit"
            )

        params = urllib.parse.urlencode({
            "symbol": symbol,
            "tf": "1m",
            "limit": 100
        })

        req = urllib.request.Request(
            BASE_URL + "?" + params,
            headers={
                "User-Agent": "QX-QUANT/2.0",
                "Accept": "application/json"
            }
        )

        self.last_request = int(time.time())
        self.request_count += 1
        self.total_requests += 1

        try:
            with urllib.request.urlopen(
                req, timeout=25
            ) as response:

                raw = response.read().decode("utf-8")

                data = json.loads(raw)

        except urllib.error.HTTPError as exc:
            raise RuntimeError(
                self._handle_http_error(exc)
            )

        except Exception as exc:
            raise RuntimeError(
                "Feed connection failed: " + str(exc)
            )

        if not isinstance(data, dict):
            raise RuntimeError("Invalid feed response")

        if not data.get("ok"):
            raise RuntimeError(
                str(data.get("message", "Feed returned no data"))
            )

        if data.get("symbol") != symbol:
            raise RuntimeError("Symbol mismatch")

        result = []

        for c in data.get("candles", []):

            try:
                timestamp = int(c["time"])

                if timestamp > 10_000_000_000:
                    timestamp //= 1000

                item = {
                    "time": timestamp,
                    "open": float(c["open"]),
                    "high": float(c["high"]),
                    "low": float(c["low"]),
                    "close": float(c["close"]),
                    "complete": bool(
                        c.get("complete", False)
                    )
                }

                values = [
                    item["open"],
                    item["high"],
                    item["low"],
                    item["close"]
                ]

                if timestamp <= 0:
                    continue

                if not all(
                    math.isfinite(v) and v > 0
                    for v in values
                ):
                    continue

                if item["high"] < max(
                    item["open"],
                    item["low"],
                    item["close"]
                ):
                    continue

                if item["low"] > min(
                    item["open"],
                    item["high"],
                    item["close"]
                ):
                    continue

                # Reject future candles.
                if timestamp > time.time() + 60:
                    continue

                result.append(item)

            except (
                KeyError,
                TypeError,
                ValueError,
                OverflowError
            ):
                continue

        # Sort and remove duplicate timestamps.
        unique = {
            c["time"]: c for c in result
        }

        result = [
            unique[t]
            for t in sorted(unique)
        ]

        if not result:
            raise RuntimeError("No valid candles")

        return result

    def _set_wait(self, symbol, reason):

        with self.lock:
            old = self.symbol_results.get(symbol, {})

            self.symbol_results[symbol] = {
                "status": "WAIT",
                "received": old.get("received", 0),
                "saved": 0,
                "candles": [],
                "last_price": old.get("last_price"),
                "last_time": old.get("last_time"),
                "age_seconds": old.get("age_seconds"),
                "reason": reason
            }

    def scan_once(self):

        if time.time() < self.blocked_until:
            return 0

        if time.time() < self.next_scan_at:
            return 0

        total_saved = 0
        errors = []

        self.request_count = 0

        for symbol in self.assets:

            if not self.running:
                break

            if time.time() < self.blocked_until:
                break

            if symbol not in PUBLIC_SYMBOLS:

                self._set_wait(
                    symbol,
                    "No verified keyless public feed for this pair"
                )

                continue

            try:
                candles = self.fetch(symbol)

                completed = [
                    c for c in candles
                    if c["complete"]
                ]

                saved = 0

                if completed:
                    saved = self.store.add_many(
                        symbol, completed
                    )

                total_saved += saved

                latest = (
                    completed[-1]
                    if completed else None
                )

                age = (
                    int(time.time()) - latest["time"]
                    if latest else None
                )

                fresh = (
                    latest is not None
                    and age is not None
                    and 0 <= age <= MAX_AGE
                )

                with self.lock:

                    self.symbol_results[symbol] = {
                        "status": (
                            "CONNECTED" if fresh else "WAIT"
                        ),
                        "received": len(candles),
                        "saved": saved,
                        "candles": candles,
                        "last_price": (
                            latest["close"] if latest else None
                        ),
                        "last_time": (
                            latest["time"] if latest else None
                        ),
                        "age_seconds": age,
                        "reason": (
                            "Fresh completed candle"
                            if fresh else
                            "No fresh completed candle"
                        )
                    }

            except Exception as exc:

                errors.append(
                    symbol + ": " + str(exc)
                )

                log.exception(
                    "Feed error for %s", symbol
                )

                self._set_wait(symbol, str(exc))

            if time.time() < self.blocked_until:
                break

            if self.running:
                self.stop_event.wait(2)

        with self.lock:

            self.last_update = int(time.time())
            self.last_saved = total_saved
            self.last_error = (
                "; ".join(errors) if errors else None
            )

            if time.time() < self.blocked_until:
                self.status = "RATE_LIMITED"

            elif any(
                x["status"] == "CONNECTED"
                for x in self.symbol_results.values()
            ):
                self.status = "CONNECTED"

            else:
                self.status = "WAIT"

            self.last_cycle = self.last_update

            self.next_scan_at = max(
                self.blocked_until,
                time.time() + POLL_SECONDS
            )

        return total_saved

    def _worker(self):

        while self.running:

            try:
                self.scan_once()

            except Exception:
                log.exception("Feed worker failed")

            while self.running:

                remaining = max(
                    1,
                    int(
                        self.next_scan_at - time.time()
                    )
                )

                if remaining <= 1:
                    break

                self.stop_event.wait(
                    min(remaining, 30)
                )

                if self.stop_event.is_set():
                    self.stop_event.clear()
                    break

    def start(self):

        if self.running:
            return

        self.running = True
        self.stop_event.clear()

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="otc-public-feed"
        )

        self.thread.start()

        log.info(
            "Keyless feed started. Poll=%s seconds",
            POLL_SECONDS
        )

    def stop(self):

        self.running = False
        self.stop_event.set()

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=5)

        self.status = "STOPPED"

    def state(self):

        with self.lock:

            return {
                "status": self.status,
                "last_error": self.last_error,
                "last_request": self.last_request,
                "last_update": self.last_update,
                "last_saved": self.last_saved,
                "poll_seconds": POLL_SECONDS,
                "next_scan_at": int(self.next_scan_at),
                "retry_after": max(
                    0,
                    int(self.blocked_until - time.time())
                ),
                "live_ticks": 0,
                "live_stream_available": False,
                "keys_configured": 0,
                "request_count": self.request_count,
                "total_requests": self.total_requests,
                "symbol_results": {
                    k: dict(v)
                    for k, v in self.symbol_results.items()
                },
                "otcharts_status": "DISABLED",
                "data_mode": "KEYLESS_PUBLIC_CANDLES"
            }

    def get_status(self):
        return self.state()
