#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import logging
import requests

BASE_URL = "https://otcfeed.com"
log = logging.getLogger("OTCFeed")


class MarketQX:

    def __init__(self):
        self.api_key = os.getenv("OTCFEED_API_KEY", "").strip()
        self.session = requests.Session()
        self.session.headers.update({
            "Accept": "application/json"
        })

        if self.api_key:
            self.session.headers["Authorization"] = (
                "Bearer " + self.api_key
            )

        self.connected = False
        self.last_error = None
        self.last_success = None
        self.symbols = []

    def _get(self, endpoint, params=None):

        if not self.api_key:
            raise RuntimeError("OTCFEED_API_KEY missing")

        response = self.session.get(
            BASE_URL + endpoint,
            params=params or {},
            timeout=20
        )

        try:
            data = response.json()
        except ValueError:
            raise RuntimeError(
                "OTCFeed returned invalid JSON: HTTP "
                + str(response.status_code)
            )

        if response.status_code >= 400:
            raise RuntimeError(
                "OTCFeed HTTP " + str(response.status_code)
            )

        if not data.get("ok", False):
            raise RuntimeError(
                str(data.get("error", "API request failed"))
            )

        return data

    def connect(self):

        try:
            data = self._get("/v1/symbols")

            self.symbols = data.get("symbols", [])

            self.connected = True
            self.last_error = None
            self.last_success = int(time.time())

            return True

        except Exception as error:

            self.connected = False
            self.last_error = str(error)

            log.exception("OTCFeed connection failed")

            return False

    def available_quotex_symbols(self):

        return [
            item.get("symbol")
            for item in self.symbols
            if str(item.get("broker", "")).lower() == "quotex"
            and item.get("symbol")
        ]

    def load_history(self, symbol, limit=300):

        data = self._get(
            "/v1/candles",
            {
                "symbol": symbol,
                "tf": "1m",
                "limit": limit
            }
        )

        candles = data.get("candles", [])

        result = []

        for candle in candles:

            if candle.get("complete") is not True:
                continue

            result.append({
                "time": int(candle["time"]),
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"]),
                "volume": float(candle.get("volume", 0) or 0)
            })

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
            "provider": "OTCFeed REST",
            "data_delay": "15 minutes on Free plan"
        }

    def close(self):
        self.session.close()
        self.connected = False