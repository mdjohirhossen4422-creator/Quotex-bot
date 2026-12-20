#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import logging
import requests

BASE_URL = "https://otcharts.com"
log = logging.getLogger("OTCharts")


class MarketQX:

    def __init__(self):
        self.api_key = os.getenv("OTCHARTS_API_KEY", "").strip()
        self.session = requests.Session()
        self.session.headers.update({
            "Accept": "application/json",
            "Authorization": "Bearer " + self.api_key
        })

        self.connected = False
        self.last_error = None
        self.last_success = None
        self.symbols = []

    def _get(self, endpoint, params=None):
        if not self.api_key:
            raise RuntimeError("OTCHARTS_API_KEY missing")

        response = self.session.get(
            BASE_URL + endpoint,
            params=params or {},
            timeout=25
        )

        if response.status_code >= 400:
            raise RuntimeError(
                "OTCharts HTTP "
                + str(response.status_code)
                + ": "
                + response.text[:300]
            )

        try:
            data = response.json()
        except ValueError:
            raise RuntimeError("OTCharts returned invalid JSON")

        if not isinstance(data, dict):
            raise RuntimeError("Unexpected OTCharts response")

        return data

    def connect(self):
        try:
            data = self._get(
                "/v1/symbols",
                {"venue": "quotex"}
            )

            self.symbols = data.get("symbols", [])

            if not isinstance(self.symbols, list):
                raise RuntimeError("Invalid symbols response")

            self.connected = True
            self.last_error = None
            self.last_success = int(time.time())

            log.info(
                "OTCharts connected. Symbols: %s",
                len(self.symbols)
            )
            return True

        except Exception as error:
            self.connected = False
            self.last_error = str(error)
            log.exception("OTCharts connection failed")
            return False

    def available_quotex_symbols(self):
        result = []

        for item in self.symbols:
            if isinstance(item, dict):
                symbol = item.get("symbol")
                if symbol:
                    result.append(symbol)

        return result

    def load_history(self, symbol, limit=100):
        data = self._get(
            "/v1/candles",
            {
                "venue": "quotex",
                "symbol": symbol,
                "tf": 60,
                "limit": min(int(limit), 300)
            }
        )

        candles = data.get("candles", [])
        if not isinstance(candles, list):
            raise RuntimeError("Invalid candle response")

        result = []
        current_minute = int(time.time() // 60) * 60

        for candle in candles:
            try:
                candle_time = int(candle["time"])

                # Only completed M1 candles
                if candle_time + 60 > current_minute:
                    continue

                result.append({
                    "time": candle_time,
                    "open": float(candle["open"]),
                    "high": float(candle["high"]),
                    "low": float(candle["low"]),
                    "close": float(candle["close"]),
                    "volume": float(candle.get("volume", 0) or 0)
                })

            except (KeyError, TypeError, ValueError):
                continue

        result.sort(key=lambda x: x["time"])

        self.connected = True
        self.last_error = None
        self.last_success = int(time.time())

        return result

    def status(self):
        return {
            "connected": self.connected,
            "transport_connected": self.connected,
            "last_error": self.last_error,
            "last_success": self.last_success,
            "symbol_count": len(self.symbols),
            "provider": "OTCharts REST",
            "venue": "quotex",
            "timeframe": "1m",
            "live_stream": False,
            "note": "Free plan has no live streaming"
        }

    def close(self):
        self.session.close()
        self.connected = False