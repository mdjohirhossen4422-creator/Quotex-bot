import json
import time
import logging
import threading
import urllib.parse
import urllib.request
import urllib.error
import inspect

log = logging.getLogger("MultiFeed")

BASE_URL = "https://otcfeed.com/v1/candles"

SUPPORTED_SYMBOLS = [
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

PERIOD = 60
POLL_SECONDS = 60


class FeedError(RuntimeError):
    def __init__(self, message, status="ERROR", retry_after=0):
        super().__init__(message)
        self.status = status
        self.retry_after = max(0, int(retry_after or 0))


class MultiFeed:

    def __init__(self, assets=None, periods=None, store=None):
        self.assets = list(assets or ALL_SYMBOLS)
        self.periods = list(periods or [PERIOD])
        self.store = store

        self.running = False
        self.thread = None
        self.lock = threading.RLock()

        self.status = "STARTING"
        self.last_error = None
        self.last_request = None
        self.last_update = None
        self.last_saved = 0
        self.retry_after = 0

        self.live_ticks = 0
        self.live_stream_available = False

        self.symbol_results = {
            s: {
                "status": "WAIT",
                "received": 0,
                "saved": 0,
                "skipped": 0,
                "candles": [],
                "last_price": None,
                "last_time": None,
                "reason": "Waiting for public data"
            }
            for s in self.assets
        }

    def _request(self, symbol):
        params = urllib.parse.urlencode({
            "symbol": symbol,
            "tf": "1m",
            "limit": 100
        })

        url = BASE_URL + "?" + params

        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "QX-QUANT-Dashboard/1.0",
                "Accept": "application/json"
            }
        )

        try:
            with urllib.request.urlopen(
                request, timeout=15
            ) as response:
                if response.status != 200:
                    raise FeedError(
                        "HTTP " + str(response.status),
                        "HTTP_ERROR"
                    )

                data = json.loads(
                    response.read().decode("utf-8")
                )

        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                raise FeedError(
                    "OTCFeed rate limit reached",
                    "RATE_LIMITED",
                    300
                )

            raise FeedError(
                "OTCFeed HTTP error: " + str(exc.code),
                "HTTP_ERROR",
                60
            )

        except Exception as exc:
            raise FeedError(
                "OTCFeed connection failed: " + str(exc),
                "CONNECTION_ERROR",
                30
            )

        if not isinstance(data, dict) or not data.get("ok"):
            raise FeedError(
                "OTCFeed returned no valid data",
                "NO_DATA"
            )

        if data.get("symbol") != symbol:
            raise FeedError(
                "Symbol mismatch in API response",
                "INVALID_DATA"
            )

        candles = data.get("candles", [])

        if not isinstance(candles, list):
            raise FeedError(
                "Invalid candle list",
                "INVALID_DATA"
            )

        return candles

    def _save_candle(self, symbol, candle):
        if self.store is None:
            return False

        method = getattr(self.store, "add_candle", None)

        if not callable(method):
            return False

        try:
            signature = inspect.signature(method)
            params = signature.parameters

            aliases = {
                "symbol": symbol,
                "asset": symbol,
                "pair": symbol,
                "timestamp": candle["time"],
                "time": candle["time"],
                "ts": candle["time"],
                "open": candle["open"],
                "o": candle["open"],
                "high": candle["high"],
                "h": candle["high"],
                "low": candle["low"],
                "l": candle["low"],
                "close": candle["close"],
                "c": candle["close"],
                "volume": 0,
            }

            kwargs = {}
            unknown_required = []

            for name, parameter in params.items():
                if name in ("self",):
                    continue

                if parameter.kind in (
                    inspect.Parameter.VAR_POSITIONAL,
                    inspect.Parameter.VAR_KEYWORD
                ):
                    continue

                if name in aliases:
                    kwargs[name] = aliases[name]
                elif parameter.default is inspect.Parameter.empty:
                    unknown_required.append(name)

            if unknown_required:
                log.warning(
                    "CandleStore signature needs checking: %s",
                    unknown_required
                )
                return False

            method(**kwargs)
            return True

        except Exception as exc:
            log.warning("CandleStore save failed: %s", exc)
            return False

    def fetch(self, symbol):
        if symbol not in SUPPORTED_SYMBOLS:
            raise FeedError(
                "No keyless public preview for " + symbol,
                "WAIT_NO_PUBLIC_DATA"
            )

        candles = self._request(symbol)

        valid = []

        for candle in candles:
            try:
                item = {
                    "timestamp": int(candle["time"]),
                    "time": int(candle["time"]),
                    "open": float(candle["open"]),
                    "high": float(candle["high"]),
                    "low": float(candle["low"]),
                    "close": float(candle["close"]),
                    "complete": bool(candle.get("complete", False)),
                }

                if not all(
                    item[k] > 0
                    for k in ("open", "high", "low", "close")
                ):
                    continue

                if item["high"] < item["low"]:
                    continue

                valid.append(item)

            except (KeyError, TypeError, ValueError):
                continue

        valid.sort(key=lambda x: x["timestamp"])

        if not valid:
            raise FeedError(
                "No valid candles returned",
                "WAIT_NO_DATA"
            )

        return valid

    def scan_once(self):
        saved_total = 0
        received_total = 0
        errors = []

        for symbol in self.assets:
            if not self.running:
                break

            if symbol not in SUPPORTED_SYMBOLS:
                with self.lock:
                    self.symbol_results[symbol] = {
                        "status": "WAIT",
                        "received": 0,
                        "saved": 0,
                        "skipped": 0,
                        "candles": [],
                        "last_price": None,
                        "last_time": None,
                        "reason": "No keyless public data for this pair"
                    }
                continue

            try:
                candles = self.fetch(symbol)
                completed = [
                    c for c in candles if c["complete"]
                ]

                saved = 0

                for candle in completed:
                    if self._save_candle(symbol, candle):
                        saved += 1

                latest = candles[-1]

                result = {
                    "status": "PUBLIC_PREVIEW",
                    "received": len(candles),
                    "saved": saved,
                    "skipped": len(candles) - saved,
                    "candles": candles,
                    "last_price": latest["close"],
                    "last_time": latest["timestamp"],
                    "reason": "Public preview data; not a live stream"
                }

                with self.lock:
                    self.symbol_results[symbol] = result

                received_total += len(candles)
                saved_total += saved

            except FeedError as exc:
                errors.append(str(exc))

                with self.lock:
                    self.symbol_results[symbol] = {
                        "status": "WAIT",
                        "received": 0,
                        "saved": 0,
                        "skipped": 0,
                        "candles": [],
                        "last_price": None,
                        "last_time": None,
                        "reason": str(exc)
                    }

            except Exception as exc:
                errors.append(str(exc))
                log.exception("Pair scan failed: %s", symbol)

            # Space out public requests.
            time.sleep(2)

        with self.lock:
            self.last_request = int(time.time())
            self.last_update = int(time.time())
            self.last_saved = saved_total
            self.live_ticks = 0
            self.live_stream_available = False
            self.retry_after = 0

            if received_total:
                self.status = "PUBLIC_PREVIEW"
                self.last_error = (
                    "; ".join(errors) if errors else None
                )
            else:
                self.status = "WAIT"
                self.last_error = (
                    "; ".join(errors) if errors
                    else "No public candle data received"
                )

        return received_total

    def _worker(self):
        while self.running:
            try:
                self.scan_once()
            except Exception:
                log.exception("Feed worker error")

            for _ in range(POLL_SECONDS):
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
            name="otcfeed-public-preview"
        )

        self.thread.start()
        log.info("Keyless OTCFeed public preview started")

    def stop(self):
        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=3)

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
                "delayed_minutes": 0,
                "live_ticks": 0,
                "live_stream_available": False,
                "keys_configured": 0,
                "active_key": None,
                "key_states": {},
                "retry_after": self.retry_after,
                "symbol_results": dict(self.symbol_results),
                "otcharts_status": "DISABLED",
                "otcharts_error": "API key not used",
                "otcharts_http_status": None,
                "otcharts_symbols": [],
                "data_mode": "KEYLESS_PUBLIC_PREVIEW"
            }
