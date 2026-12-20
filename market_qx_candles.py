#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
OTCFeed REST API adapter.
Free plan: delayed candle data.
No Quotex auto-trading.
"""

import os
import time
import logging
import requests

log = logging.getLogger("OTCFeed")

BASE_URL = "https://otcfeed.com"


class MarketQX:

    def __init__(self, assets=None, periods=None, **kwargs):
        self.api_key = os.getenv("OTCFEED_API_KEY", "").strip()
        self.assets = list(assets or [])
        self.periods = list(periods or [60])

        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
            "User-Agent": "QX-Quant-Dashboard/1.0"
        })

        self.connected = False
        self.transport_connected = False
        self.ticks_received = 0
        self.last_tick = None
        self.last_event = "NOT_CONNECTED"
        self.last_error = None
        self.symbols = []

    def connect(self):
        if not self.api_key:
            self.last_error = "OTCFEED_API_KEY missing in Render Environment"
            self.last_event = "API_KEY_MISSING"
            return False

        try:
            response = self.session.get(
                f"{BASE_URL}/v1/symbols",
                timeout=25
            )

            response.raise_for_status()
            data = response.json()

            if not isinstance(data, dict) or data.get("ok") is False:
                raise RuntimeError("Invalid symbols response")

            self.symbols = data.get("symbols", [])

            if not isinstance(self.symbols, list):
                raise RuntimeError("Symbols list not found")

            self.connected = True
            self.transport_connected = True
            self.last_error = None
            self.last_event = "OTCFEED_API_CONNECTED"

            log.info("OTCFeed connected. Symbols: %s", len(self.symbols))
            return True

        except Exception as exc:
            self.connected = False
            self.transport_connected = False
            self.last_error = str(exc)
            self.last_event = "API_CONNECTION_ERROR"
            log.exception("OTCFeed connection failed")
            return False

    def available_quotex_symbols(self):
        return [
            item.get("symbol")
            for item in self.symbols
            if isinstance(item, dict)
            and str(item.get("broker", "")).lower() == "quotex"
            and item.get("symbol")
        ]

    def load_history(self, asset, period=60, offset=0, limit=500):
        if not self.connected:
            if not self.connect():
                return []

        if int(period) != 60:
            raise ValueError("This adapter supports M1 candles only")

        try:
            response = self.session.get(
                f"{BASE_URL}/v1/candles",
                params={
                    "symbol": asset,
                    "tf": "1m",
                    "limit": min(max(int(limit), 1), 5000)
                },
                timeout=30
            )

            response.raise_for_status()
            data = response.json()

            if not isinstance(data, dict) or data.get("ok") is False:
                raise RuntimeError(str(data))

            candles = data.get("candles", [])

            if not isinstance(candles, list):
                raise RuntimeError("Invalid candle response")

            self.last_error = None
            self.last_event = f"CANDLES_RECEIVED:{asset}"

            valid = []

            for candle in candles:
                if not isinstance(candle, dict):
                    continue

                try:
                    row = {
                        "time": int(candle["time"]),
                        "open": float(candle["open"]),
                        "high": float(candle["high"]),
                        "low": float(candle["low"]),
                        "close": float(candle["close"]),
                        "complete": candle.get("complete") is True
                    }

                    if row["complete"]:
                        valid.append(row)

                except (KeyError, TypeError, ValueError):
                    continue

            self.ticks_received += len(valid)
            self.last_tick = int(time.time())

            return valid

        except Exception as exc:
            self.last_error = str(exc)
            self.last_event = f"CANDLE_FETCH_ERROR:{asset}"
            log.exception("Candle fetch failed for %s", asset)
            return []

    def status(self):
        return {
            "connected": self.connected,
            "transport_connected": self.transport_connected,
            "ticks_received": self.ticks_received,
            "last_tick": self.last_tick,
            "last_event": self.last_event,
            "last_error": self.last_error,
            "symbols_count": len(self.symbols),
            "data_mode": "FREE_PLAN_DELAYED_DATA"
        }

    def close(self):
        self.connected = False
        self.transport_connected = False

        try:
            self.session.close()
        except Exception:
            pass