#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Biquote public Forex/CFD adapter.
This is NOT a verified Quotex OTC feed.
"""

import logging
from datetime import datetime

import requests

BASE_URL = "https://biquote.io"
TIMEOUT = 12

log = logging.getLogger("MarketDataAPI")


def timestamp(value):
    if value is None:
        return 0.0

    if isinstance(value, (int, float)):
        value = float(value)

        if value > 100000000000:
            return value / 1000

        return value

    try:
        return datetime.fromisoformat(
            str(value).replace("Z", "+00:00")
        ).timestamp()

    except (TypeError, ValueError):
        return 0.0


class MarketQX:
    def __init__(self):
        self.session = requests.Session()

        self.session.headers.update({
            "User-Agent": "QX-Quant-Dashboard/3.0",
            "Accept": "application/json"
        })

    def get_json(self, path, params=None):
        try:
            response = self.session.get(
                BASE_URL + path,
                params=params,
                timeout=TIMEOUT
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as exc:
            log.warning("API request failed: %s", exc)
            return None

        except ValueError as exc:
            log.warning("Invalid API JSON: %s", exc)
            return None

    def get_pairs(self):
        data = self.get_json("/api/active")

        if isinstance(data, dict):
            data = data.get(
                "items",
                data.get("data", [])
            )

        if not isinstance(data, list):
            return []

        result = []

        for item in data:
            if not isinstance(item, dict):
                continue

            symbol = str(
                item.get("name")
                or item.get("symbol")
                or ""
            ).upper().strip()

            kind = str(
                item.get("type") or ""
            ).lower()

            exchange = str(
                item.get("exchange") or ""
            ).lower()

            if not symbol:
                continue

            if not (
                kind == "forex"
                or exchange == "forex"
            ):
                continue

            result.append({
                "symbol": symbol,
                "name": item.get(
                    "description", symbol
                ),
                "type": "Forex",
                "source": item.get(
                    "source", "Biquote"
                )
            })

        unique = {
            x["symbol"]: x
            for x in result
        }

        return sorted(
            unique.values(),
            key=lambda x: x["symbol"]
        )

    def get_latest_many(self, symbols):
        symbols = list(dict.fromkeys(
            str(x).upper()
            for x in symbols
            if x
        ))

        if not symbols:
            return {}

        params = [
            ("symbols", symbol)
            for symbol in symbols[:100]
        ]

        data = self.get_json(
            "/api/latest",
            params=params
        )

        if isinstance(data, dict):
            nested = data.get("data")

            if isinstance(nested, dict):
                data = nested

            result = {}

            for key, value in data.items():
                if not isinstance(value, dict):
                    continue

                symbol = str(
                    value.get("symbol") or key
                ).upper()

                result[symbol] = value

            return result

        if isinstance(data, list):
            return {
                str(x.get("symbol", "")).upper(): x
                for x in data
                if isinstance(x, dict)
                and x.get("symbol")
            }

        return {}

    def get_candles(self, symbol, limit=120):
        symbol = str(symbol).upper()

        data = self.get_json(
            "/api/{}/ohlc".format(symbol),
            params={
                "interval": "1m",
                "limit": int(limit)
            }
        )

        if not isinstance(data, dict):
            return []

        bars = data.get(
            "bars",
            data.get("data", [])
        )

        if not isinstance(bars, list):
            return []

        result = []

        for bar in bars:
            if not isinstance(bar, dict):
                continue

            if bar.get("isOpen") is True:
                continue

            try:
                ts = timestamp(
                    bar.get("openTime")
                    or bar.get("time")
                )

                candle = {
                    "time": int(ts),
                    "open": float(bar["open"]),
                    "high": float(bar["high"]),
                    "low": float(bar["low"]),
                    "close": float(bar["close"]),
                    "volume": float(
                        bar.get(
                            "tickVolume",
                            bar.get("volume", 0)
                        ) or 0
                    )
                }

                if ts <= 0:
                    continue

                if min(
                    candle["open"],
                    candle["high"],
                    candle["low"],
                    candle["close"]
                ) <= 0:
                    continue

                if candle["high"] < max(
                    candle["open"],
                    candle["close"]
                ):
                    continue

                if candle["low"] > min(
                    candle["open"],
                    candle["close"]
                ):
                    continue

                result.append(candle)

            except (
                KeyError,
                TypeError,
                ValueError
            ):
                continue

        return sorted(
            result,
            key=lambda x: x["time"]
        )