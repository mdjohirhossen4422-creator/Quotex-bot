#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""Biquote public market-data adapter. Not Quotex OTC data."""

import logging
import requests

BASE_URL = "https://biquote.io"
TIMEOUT = 15

log = logging.getLogger("BiquoteAPI")


class MarketQX:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "QX-Quant-Signal-Dashboard/1.0",
            "Accept": "application/json",
        })

    def get_json(self, path, params=None):
        try:
            response = self.session.get(
                BASE_URL + path,
                params=params,
                timeout=TIMEOUT,
            )
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            log.warning("API request failed %s: %s", path, exc)
            return None

    def health(self):
        return self.get_json("/health")

    def get_pairs(self):
        data = self.get_json("/api/active")
        if isinstance(data, dict):
            data = data.get("items", data.get("data", data.get("symbols", [])))

        if not isinstance(data, list):
            return []

        result = []
        for item in data:
            if not isinstance(item, dict):
                continue

            symbol = item.get("name") or item.get("symbol")
            if not symbol:
                continue

            result.append({
                "symbol": str(symbol).upper(),
                "name": item.get("description", str(symbol)),
                "type": item.get("type", "Unknown"),
                "source": item.get("source", "Biquote"),
            })
        return result

    def get_latest_many(self, symbols):
        symbols = [str(s).upper() for s in symbols if s]
        if not symbols:
            return {}

        params = [("symbols", symbol) for symbol in symbols[:100]]
        data = self.get_json("/api/latest", params=params)

        if isinstance(data, dict):
            nested = data.get("data")
            if isinstance(nested, dict):
                return nested
            return data

        if isinstance(data, list):
            result = {}
            for item in data:
                if isinstance(item, dict):
                    symbol = item.get("symbol")
                    if symbol:
                        result[str(symbol).upper()] = item
            return result

        return {}

    def get_latest(self, symbol):
        data = self.get_json("/api/" + str(symbol).upper())
        return data if isinstance(data, dict) else None

    def get_candles(self, symbol, limit=120):
        data = self.get_json(
            "/api/{}/ohlc".format(str(symbol).upper()),
            params={"interval": "1m", "limit": min(1000, max(1, int(limit)))},
        )

        if not isinstance(data, dict):
            return []

        bars = data.get("bars", data.get("data", []))
        if not isinstance(bars, list):
            return []

        result = []
        for item in bars:
            if not isinstance(item, dict):
                continue

            # Current unfinished bar is built from live ticks.
            if item.get("isOpen") is True:
                continue

            try:
                stamp = item.get("openTime") or item.get("time")
                if isinstance(stamp, str):
                    from datetime import datetime
                    stamp = datetime.fromisoformat(
                        stamp.replace("Z", "+00:00")
                    ).timestamp()

                candle = {
                    "time": int(float(stamp)),
                    "open": float(item["open"]),
                    "high": float(item["high"]),
                    "low": float(item["low"]),
                    "close": float(item["close"]),
                    "volume": float(item.get("tickVolume", item.get("volume", 0)) or 0),
                }

                if min(
                    candle["open"], candle["high"],
                    candle["low"], candle["close"]
                ) <= 0:
                    continue

                if candle["high"] < max(candle["open"], candle["close"]):
                    continue

                if candle["low"] > min(candle["open"], candle["close"]):
                    continue

                result.append(candle)
            except (TypeError, ValueError, KeyError):
                continue

        return sorted(result, key=lambda x: x["time"])
