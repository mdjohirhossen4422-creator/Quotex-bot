import os
import time
import logging
import threading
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

        self.base_url = os.getenv("OTCFEED_BASE_URL", "").rstrip("/")
        self.api_key = os.getenv("OTCFEED_API_KEY", "")
        self.venue = os.getenv("OTCHARTS_VENUE", VENUE)

    def _headers(self):
        headers = {
            "Accept": "application/json",
            "User-Agent": "QX-Quant/1.0"
        }
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
            headers["X-API-Key"] = self.api_key
        return headers

    def _request(self, path, params):
        if not self.base_url:
            raise OTCFeedError(
                "OTCFEED_BASE_URL is missing. Configure the provider endpoint."
            )

        url = self.base_url + "/" + path.lstrip("/")

        response = self.session.get(
            url,
            params=params,
            headers=self._headers(),
            timeout=20
        )
        response.raise_for_status()

        data = response.json()

        if isinstance(data, dict):
            if data.get("success") is False or data.get("error"):
                raise OTCFeedError(str(data.get("error", data)))

        return data

    def _extract_rows(self, data):
        if isinstance(data, list):
            return data

        if isinstance(data, dict):
            for key in ("candles", "data", "results", "history"):
                value = data.get(key)
                if isinstance(value, list):
                    return value

        return []

    def _normalize(self, row):
        if isinstance(row, dict):
            ts = row.get("timestamp", row.get("time", row.get("t")))
            op = row.get("open", row.get("o"))
            hi = row.get("high", row.get("h"))
            lo = row.get("low", row.get("l"))
            cl = row.get("close", row.get("c"))
        elif isinstance(row, (list, tuple)) and len(row) >= 5:
            ts, op, cl, hi, lo = row[:5]
        else:
            return None

        if any(v is None for v in (ts, op, hi, lo, cl)):
            return None

        try:
            ts = int(float(ts))
            if ts > 10_000_000_000:
                ts //= 1000

            op, hi, lo, cl = map(float, (op, hi, lo, cl))

            if not all(map(lambda x: x == x and abs(x) != float("inf"),
                           (op, hi, lo, cl))):
                return None

            if hi < max(op, cl) or lo > min(op, cl) or hi < lo:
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
        # Provider-specific endpoint must be configured.
        data = self._request(
            "candles",
            {
                "symbol": symbol,
                "period": int(period),
                "limit": int(limit),
                "venue": self.venue
            }
        )

        rows = self._extract_rows(data)
        saved = 0

        now = int(time.time())

        for raw in rows:
            candle = self._normalize(raw)
            if not candle:
                continue

            # Do not save the currently forming candle.
            if candle["timestamp"] + int(period) > now:
                continue

            if self.store.save_candle(symbol, period, candle):
                saved += 1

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
            period,
            limit,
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
                        total += self.fetch_candles(symbol, period)

                self.connection = "CONNECTED"
                self.last_error = None

                if self.verbose:
                    log.info("Feed cycle saved %s candles", total)

            except Exception as exc:
                self.connection = "ERROR"
                self.last_error = str(exc)
                log.exception("OTCFeed error")

            time.sleep(15)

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