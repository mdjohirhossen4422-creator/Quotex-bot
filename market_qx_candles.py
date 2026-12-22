#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - OTCFEED M1 CANDLE ADAPTER
Free delayed Quotex OTC candle feed.
Signal-only. No auto trading.
"""

from __future__ import annotations

import os
import time
import logging
import threading
from datetime import datetime, timezone

import requests

log = logging.getLogger("OTCFEED")

BASE_URL = "https://otcfeed.com"
VENUE = "quotex"
PERIOD = 60

API_KEY = os.getenv("OTCFEED_API_KEY", "").strip()
POLL_INTERVAL = max(
    300,
    int(os.getenv("OTCFEED_POLL_INTERVAL", "600"))
)

PREFERRED_SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]


# Compatibility names required by candle_store.py.
# The OTCFeed adapter below does not use MarketQX.
class MarketQX:
    def __init__(self, *args, **kwargs):
        raise RuntimeError(
            "MarketQX is not used. Configure OTCFEED_API_KEY "
            "and use the OTCFeed MultiFeed adapter."
        )


class CandleBuilder:
    def __init__(self, *args, **kwargs):
        raise RuntimeError(
            "CandleBuilder is not used by the delayed OTCFeed adapter."
        )


class MultiFeed:

    def __init__(
        self,
        store,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True,
        **kwargs
    ):
        self.store = store
        self.assets_requested = list(assets or [])
        self.periods = list(periods or [PERIOD])
        self.verbose = verbose

        self.symbols = []
        self.assets = []
        self.error = None
        self.status_text = "NOT_STARTED"
        self.last_update = None

        self.ticks = 0
        self.candles_saved = 0
        self.last_saved = 0

        self._stop = threading.Event()
        self._thread = None
        self._lock = threading.RLock()

        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": "Bearer " + API_KEY,
            "Accept": "application/json",
            "User-Agent": "QX-QUANT-OTCFeed/1.0",
        })

        # Compatibility with dashboard.py
        if not hasattr(self.store, "get_candle_count"):
            self.store.get_candle_count = self._get_candle_count

        if not hasattr(self.store, "get_tick_count"):
            self.store.get_tick_count = self._get_tick_count

        self._validate_store()

    @property
    def status(self):
        return self.status_text

    def _validate_store(self):
        if not callable(getattr(self.store, "save_candle", None)):
            raise RuntimeError(
                "CandleStore.save_candle() is required."
            )

        if not callable(getattr(self.store, "get_candles", None)):
            raise RuntimeError(
                "CandleStore.get_candles() is required."
            )

    def _get_candle_count(self):
        try:
            return int(self.store.count())
        except Exception:
            return 0

    def _get_tick_count(self):
        try:
            return int(self.store.tick_count)
        except Exception:
            return 0

    def _request(self, endpoint, params=None):

        if not API_KEY:
            raise RuntimeError(
                "OTCFEED_API_KEY is missing in Render Environment."
            )

        response = self.session.get(
            BASE_URL + endpoint,
            params=params,
            timeout=30,
        )

        if response.status_code == 401:
            raise RuntimeError(
                "OTCFeed API key is invalid or unauthorized."
            )

        if response.status_code == 402:
            raise RuntimeError(
                "OTCFeed API plan/payment restriction (HTTP 402)."
            )

        if response.status_code == 403:
            raise RuntimeError(
                "OTCFeed access denied (HTTP 403)."
            )

        if response.status_code == 429:
            raise RuntimeError(
                "OTCFeed rate limit reached (HTTP 429)."
            )

        response.raise_for_status()

        try:
            data = response.json()
        except ValueError:
            raise RuntimeError(
                "OTCFeed returned invalid JSON."
            )

        if isinstance(data, dict) and data.get("error"):
            raise RuntimeError(str(data["error"]))

        return data

    @staticmethod
    def _items(data):

        if isinstance(data, list):
            return data

        if isinstance(data, dict):
            for key in (
                "data",
                "symbols",
                "candles",
                "results",
                "items",
            ):
                value = data.get(key)
                if isinstance(value, list):
                    return value

        return []

    def _load_symbols(self):

        data = self._request("/v1/symbols")
        items = self._items(data)

        found = []

        for item in items:

            if isinstance(item, str):
                symbol = item
                broker = "quotex"

            elif isinstance(item, dict):
                symbol = (
                    item.get("symbol")
                    or item.get("id")
                    or item.get("name")
                )

                broker = str(
                    item.get("broker")
                    or item.get("venue")
                    or "quotex"
                ).lower()

            else:
                continue

            if not symbol:
                continue

            symbol = str(symbol)

            if not symbol.lower().endswith("_otc"):
                continue

            if broker not in ("quotex", "qx", "otc", ""):
                continue

            found.append(symbol)

        ordered = [
            s for s in PREFERRED_SYMBOLS
            if s in found
        ]

        ordered.extend(
            s for s in found
            if s not in ordered
        )

        if self.assets_requested:
            requested = set(self.assets_requested)
            selected = [
                s for s in ordered
                if s in requested
            ]

            if selected:
                ordered = selected

        self.symbols = ordered[:5]
        self.assets = list(self.symbols)

        if not self.symbols:
            raise RuntimeError(
                "No Quotex OTC symbols returned by OTCFeed."
            )

        log.info(
            "OTCFeed symbols loaded: %s",
            self.symbols
        )

    @staticmethod
    def _timestamp(value):

        if value is None:
            return None

        try:
            if isinstance(value, (int, float)):
                stamp = float(value)

            elif isinstance(value, str):
                try:
                    stamp = float(value)
                except ValueError:
                    parsed = datetime.fromisoformat(
                        value.replace("Z", "+00:00")
                    )

                    if parsed.tzinfo is None:
                        parsed = parsed.replace(
                            tzinfo=timezone.utc
                        )

                    stamp = parsed.timestamp()

            else:
                return None

            if stamp > 10_000_000_000:
                stamp /= 1000.0

            if stamp <= 0:
                return None

            return int(stamp)

        except (ValueError, TypeError, OverflowError):
            return None

    @staticmethod
    def _is_complete(candle):

        value = candle.get(
            "complete",
            candle.get("is_complete", False)
        )

        if value is True:
            return True

        if isinstance(value, str):
            return value.strip().lower() in (
                "true",
                "1",
                "yes",
                "complete",
            )

        if isinstance(value, (int, float)):
            return value == 1

        return False

    def _save_candle(self, symbol, candle):

        if not isinstance(candle, dict):
            return False

        if not self._is_complete(candle):
            return False

        timestamp = self._timestamp(
            candle.get("timestamp")
            or candle.get("time")
            or candle.get("open_time")
            or candle.get("t")
        )

        try:
            open_price = float(
                candle.get("open", candle.get("o"))
            )

            high_price = float(
                candle.get("high", candle.get("h"))
            )

            low_price = float(
                candle.get("low", candle.get("l"))
            )

            close_price = float(
                candle.get("close", candle.get("c"))
            )

        except (TypeError, ValueError):
            return False

        if timestamp is None:
            return False

        prices = (
            open_price,
            high_price,
            low_price,
            close_price,
        )

        if any(
            p <= 0 or p != p or p == float("inf")
            for p in prices
        ):
            return False

        if high_price < max(open_price, close_price, low_price):
            return False

        if low_price > min(open_price, close_price, high_price):
            return False

        normalized = {
            "timestamp": timestamp,
            "time": timestamp,
            "open": open_price,
            "high": high_price,
            "low": low_price,
            "close": close_price,
            "volume": 0,
        }

        try:
            # Exact interface from the user's candle_store.py
            saved = self.store.save_candle(
                symbol,
                PERIOD,
                normalized,
            )

            return bool(saved)

        except Exception:
            log.exception(
                "Candle database save failed: %s",
                symbol
            )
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

        items = self._items(data)
        saved = 0

        for candle in items:

            if self._stop.is_set():
                break

            if self._save_candle(symbol, candle):
                saved += 1

        return saved, len(items)

    def poll_once(self):

        with self._lock:
            self.status_text = "CONNECTING"
            self.error = None

        self._load_symbols()

        total_saved = 0
        total_received = 0
        errors = []

        for symbol in self.symbols:

            if self._stop.is_set():
                break

            try:
                saved, received = self._load_candles(symbol)

                total_saved += saved
                total_received += received

                log.info(
                    "OTCFeed %s: received=%s saved=%s",
                    symbol,
                    received,
                    saved,
                )

            except Exception as exc:
                errors.append(
                    "{}: {}".format(symbol, exc)
                )

                log.exception(
                    "OTCFeed candle request failed: %s",
                    symbol
                )

        with self._lock:

            self.last_update = datetime.now(
                timezone.utc
            ).isoformat()

            self.last_saved = total_saved
            self.candles_saved += total_saved

            if errors:
                self.error = "; ".join(errors)

            if errors and total_received == 0:
                self.status_text = "ERROR"

            elif total_received > 0:
                self.status_text = "CONNECTED"

            else:
                self.status_text = "NO_CANDLES"

        log.info(
            "OTCFeed poll complete: symbols=%s "
            "received=%s saved=%s ticks=0 status=%s",
            len(self.symbols),
            total_received,
            total_saved,
            self.status_text,
        )

        return total_saved

    def _run(self):

        while not self._stop.is_set():

            try:
                self.poll_once()

            except Exception as exc:

                with self._lock:
                    self.error = str(exc)
                    self.status_text = "ERROR"

                log.exception("OTCFeed polling error")

            self._stop.wait(POLL_INTERVAL)

    def start(self):

        if self._thread and self._thread.is_alive():
            return

        self._stop.clear()

        self._thread = threading.Thread(
            target=self._run,
            name="OTCFeed-M1",
            daemon=True,
        )

        self._thread.start()

    def get_candles(self, asset, period=60, limit=200, **kwargs):

        period = kwargs.get("timeframe", period)

        return self.store.get_candles(
            asset,
            period,
            limit,
        )

    def feed_status(self):

        return {
            "connection": self.status_text,
            "symbols": list(self.symbols),
            "candles_saved": self.candles_saved,
            "last_saved": self.last_saved,
            "ticks": 0,
            "last_update": self.last_update,
            "error": self.error,
        }

    def close(self):

        self._stop.set()

        if self._thread:
            self._thread.join(timeout=5)

        try:
            self.session.close()
        except Exception:
            pass

        self.status_text = "STOPPED"


if __name__ == "__main__":

    print("OTCFeed M1 adapter")
    print("API key configured:", bool(API_KEY))
    print("Polling interval:", POLL_INTERVAL, "seconds")
    print("Venue:", VENUE)