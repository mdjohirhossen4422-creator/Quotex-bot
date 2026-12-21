#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import logging
import requests

logger = logging.getLogger(__name__)

BASE_URL = os.getenv(
    "MARKET_API_URL",
    "https://biquote.com"
).rstrip("/")

TIMEOUT = 12


class MarketQX:
    """
    Public market-data adapter.
    Provider response must be verified before using it
    as a source of live Quotex OTC data.
    """

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json",
        })

    def get_json(self, path):
        url = BASE_URL + path

        try:
            response = self.session.get(
                url,
                timeout=TIMEOUT
            )
            response.raise_for_status()
            return response.json()

        except requests.RequestException as exc:
            logger.warning("Market request failed: %s", exc)
            return None

        except ValueError:
            logger.warning("Invalid JSON response")
            return None

    def get_pairs(self):
        data = self.get_json("/api/active")

        if not data:
            return []

        if isinstance(data, dict):
            data = data.get("data", data.get("pairs", []))

        if not isinstance(data, list):
            return []

        return [
            item for item in data
            if isinstance(item, dict)
            and item.get("symbol")
        ]

    def get_latest(self, symbol):
        data = self.get_json("/api/latest")

        if not data:
            return None

        if isinstance(data, dict):
            data = data.get("data", data)

        if isinstance(data, dict):
            return data.get(symbol)

        if isinstance(data, list):
            for item in data:
                if (
                    isinstance(item, dict)
                    and item.get("symbol") == symbol
                ):
                    return item

        return None

    def get_candles(self, symbol, limit=100):
        path = f"/api/{symbol}/ohlc?period=60&limit={int(limit)}"
        data = self.get_json(path)

        if not data:
            return []

        if isinstance(data, dict):
            data = data.get("data", data.get("bars", []))

        if not isinstance(data, list):
            return []

        candles = []

        for item in data:
            if not isinstance(item, dict):
                continue

            try:
                candle = {
                    "time": int(
                        item.get("openTime", item.get("time"))
                    ),
                    "open": float(item["open"]),
                    "high": float(item["high"]),
                    "low": float(item["low"]),
                    "close": float(item["close"]),
                }

                if candle["high"] < candle["low"]:
                    continue

                candles.append(candle)

            except (KeyError, TypeError, ValueError):
                continue

        return candles


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    market = MarketQX()

    while True:
        pairs = market.get_pairs()
        print("Pairs:", len(pairs))

        for pair in pairs[:5]:
            print(pair)

        time.sleep(15)
