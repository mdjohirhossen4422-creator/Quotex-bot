import os
import time
import logging
import threading
from datetime import datetime, timezone

import requests

log = logging.getLogger("OTCFEED")

BASE_URL = "https://otcfeed.com"
API_KEY = os.getenv("OTCFEED_API_KEY", "").strip()
POLL_INTERVAL = max(300, int(os.getenv("OTCFEED_POLL_INTERVAL", "600")))

VENUE = "quotex"


class MultiFeed:
    def __init__(
        self,
        store,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True,
    ):
        self.store = store
        self.assets = assets or []
        self.periods = periods or [60]
        self.wait_instruments = wait_instruments
        self.verbose = verbose

        self.symbols = []
        self.error = None
        self.status = "NOT_STARTED"
        self.last_update = None
        self.tick_count = 0

        self._stop = threading.Event()
        self._thread = None
        self._session = requests.Session()
        self._session.headers.update({
            "Authorization": f"Bearer {API_KEY}",
            "Accept": "application/json",
            "User-Agent": "QX-Quant-OTCFeed/1.0",
        })

        self._prepare_store()

    def _prepare_store(self):
        if not hasattr(self.store, "get_candle_count"):
            self.store.get_candle_count = self._get_candle_count

        if not hasattr(self.store, "get_tick_count"):
            self.store.get_tick_count = lambda: 0

        original = getattr(self.store, "get_candles", None)

        if original and not getattr(self.store, "_otcfeed_wrapped", False):
            def compatible_get_candles(*args, **kwargs):
                kwargs.pop("completed_only", None)
                return original(*args, **kwargs)

            self.store.get_candles = compatible_get_candles
            self.store._otcfeed_wrapped = True

    def _get_candle_count(self):
        try:
            if hasattr(self.store, "conn"):
                row = self.store.conn.execute(
                    "SELECT COUNT(*) FROM candles"
                ).fetchone()
                return int(row[0]) if row else 0
        except Exception:
            pass
        return 0

    def _request(self, endpoint, params=None):
        if not API_KEY:
            raise RuntimeError("OTCFEED_API_KEY environment variable is missing")

        response = self._session.get(
            BASE_URL + endpoint,
            params=params,
            timeout=25,
        )

        if response.status_code == 401:
            raise RuntimeError("OTCFeed API key invalid or unauthorized")

        if response.status_code == 403:
            raise RuntimeError(
                "OTCFeed access denied. Free plan may not support this endpoint."
            )

        response.raise_for_status()
        data = response.json()

        if isinstance(data, dict) and data.get("error"):
            raise RuntimeError(str(data["error"]))

        return data

    @staticmethod
    def _items(data):
        if isinstance(data, list):
            return data

        if isinstance(data, dict):
            for key in ("data", "symbols", "candles", "results", "items"):
                value = data.get(key)
                if isinstance(value, list):
                    return value

        return []

    def _load_symbols(self):
        data = self._request("/v1/symbols")
        items = self._items(data)

        found = []

        for item in items:
            if not isinstance(item, dict):
                continue

            symbol = (
                item.get("symbol")
                or item.get("id")
                or item.get("name")
            )

            if not symbol:
                continue

            symbol = str(symbol)

            broker = str(
                item.get("broker", item.get("venue", "quotex"))
            ).lower()

            if not symbol.lower().endswith("_otc"):
                continue

            if broker not in ("quotex", "qx", "otc", ""):
                continue

            found.append(symbol)

        preferred = [
            "AUDCHF_otc",
            "USDBDT_otc",
            "EURUSD_otc",
            "GBPUSD_otc",
            "USDJPY_otc",
        ]

        ordered = [s for s in preferred if s in found]
        ordered.extend(s for s in found if s not in ordered)

        if self.assets:
            requested = set(self.assets)
            selected = [s for s in ordered if s in requested]
            if selected:
                ordered = selected

        self.symbols = ordered[:5]

        if not self.symbols:
            raise RuntimeError("No Quotex OTC symbols returned by OTCFeed")

    @staticmethod
    def _timestamp(value):
        if isinstance(value, (int, float)):
            stamp = float(value)
            if stamp > 10_000_000_000:
                stamp /= 1000
            return int(stamp)

        if isinstance(value, str):
            try:
                parsed = datetime.fromisoformat(
                    value.replace("Z", "+00:00")
                )
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return int(parsed.timestamp())
            except ValueError:
                return None

        return None

    def _save_candle(self, symbol, candle):
        if not isinstance(candle, dict):
            return False

        complete = candle.get("complete", candle.get("is_complete", False))

        if complete is not True:
            return False

        timestamp = self._timestamp(
            candle.get("timestamp")
            or candle.get("time")
            or candle.get("open_time")
            or candle.get("t")
        )

        try:
            open_price = float(candle.get("open", candle.get("o")))
            high_price = float(candle.get("high", candle.get("h")))
            low_price = float(candle.get("low", candle.get("l")))
            close_price = float(candle.get("close", candle.get("c")))
        except (TypeError, ValueError):
            return False

        if timestamp is None:
            return False

        if min(open_price, high_price, low_price, close_price) <= 0:
            return False

        if high_price < max(open_price, close_price, low_price):
            return False

        if low_price > min(open_price, close_price, high_price):
            return False

        row = [
            timestamp,
            open_price,
            close_price,
            high_price,
            low_price,
        ]

        try:
            self.store.add_candle(symbol, 60, row)
            return True
        except TypeError:
            try:
                self.store.add_candle(symbol, row)
                return True
            except Exception:
                log.exception("Candle save failed: %s", symbol)
                return False
        except Exception:
            log.exception("Candle save failed: %s", symbol)
            return False

    def _load_candles(self, symbol):
        data = self._request(
            "/v1/candles",
            {
                "symbol": symbol,
                "tf": "1m",
                "limit": 180,
            },
        )

        saved = 0

        for candle in self._items(data):
            if self._save_candle(symbol, candle):
                saved += 1

        return saved

    def poll_once(self):
        self.status = "CONNECTING"
        self._load_symbols()

        total_saved = 0
        errors = []

        for symbol in self.symbols:
            if self._stop.is_set():
                break

            try:
                total_saved += self._load_candles(symbol)
            except Exception as exc:
                errors.append(f"{symbol}: {exc}")
                log.warning("Candle request failed: %s", exc)

        self.last_update = datetime.now(timezone.utc).isoformat()

        if errors and total_saved == 0:
            self.status = "ERROR"
            self.error = "; ".join(errors)
        else:
            self.status = "CONNECTED"
            self.error = "; ".join(errors) if errors else None

        log.info(
            "OTCFeed poll complete: symbols=%s saved=%s ticks=0 status=%s",
            len(self.symbols),
            total_saved,
            self.status,
        )

        return total_saved

    def _run(self):
        while not self._stop.is_set():
            try:
                self.poll_once()
            except Exception as exc:
                self.error = str(exc)
                self.status = "ERROR"
                log.exception("OTCFeed error")

            self._stop.wait(POLL_INTERVAL)

    def start(self):
        if self._thread and self._thread.is_alive():
            return

        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="otcfeed-candles",
            daemon=True,
        )
        self._thread.start()

    def close(self):
        self._stop.set()

        if self._thread:
            self._thread.join(timeout=3)

        self._session.close()