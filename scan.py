#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA SCANNER
100 rule-based sensors | 10 analysis families
M1/M5/M15 candle analysis

Signal-only. No auto trading.
No guaranteed win rate or profit.
"""

from __future__ import annotations

import time
import math
import statistics
from typing import Any


ENGINE_NAME = "100-SENSOR ADAPTIVE HYBRID"
ENGINE_COUNT = 100
SENSOR_COUNT = 100

FAMILIES = [
    "trend",
    "momentum",
    "rsi",
    "macd",
    "breakout",
    "candle",
    "structure",
    "volatility",
    "mean_reversion",
    "tick_pressure",
]

SENSORS_PER_FAMILY = 10


# --------------------------------------------------
# DATA READER
# --------------------------------------------------

def _number(value, default=0.0):
    try:
        result = float(value)
        if math.isfinite(result):
            return result
    except Exception:
        pass
    return default


def _field(row, names, index=None):
    if isinstance(row, dict):
        for name in names:
            if name in row:
                return row[name]

    if isinstance(row, (list, tuple)) and index is not None:
        if len(row) > index:
            return row[index]

    return None


def _normalize_candle(row):
    """
    Supports common dict and tuple candle formats.
    """

    if isinstance(row, dict):
        timestamp = _field(
            row,
            ["timestamp", "time", "ts", "from", "start"],
            0
        )
        op = _field(row, ["open", "o"], 1)
        hi = _field(row, ["high", "h"], 2)
        lo = _field(row, ["low", "l"], 3)
        cl = _field(row, ["close", "c", "price"], 4)
        volume = _field(row, ["volume", "v"], 5)

    elif isinstance(row, (list, tuple)):
        timestamp = _field(row, [], 0)
        op = _field(row, [], 1)
        hi = _field(row, [], 2)
        lo = _field(row, [], 3)
        cl = _field(row, [], 4)
        volume = _field(row, [], 5)

    else:
        return None

    op = _number(op)
    hi = _number(hi)
    lo = _number(lo)
    cl = _number(cl)
    volume = _number(volume)

    if not all(math.isfinite(x) for x in [op, hi, lo, cl]):
        return None

    if op <= 0 or hi <= 0 or lo <= 0 or cl <= 0:
        return None

    if hi < lo:
        return None

    return {
        "timestamp": _number(timestamp),
        "open": op,
        "high": hi,
        "low": lo,
        "close": cl,
        "volume": volume,
    }


def _get_candles(feed, asset, period):
    if feed is None:
        return []

    methods = [
        "get_candles",
        "get",
        "load",
        "latest",
    ]

    for method_name in methods:
        method = getattr(feed, method_name, None)

        if not callable(method):
            continue

        attempts = [
            lambda: method(asset, period),
            lambda: method(asset=asset, period=period),
            lambda: method(asset, timeframe=period),
        ]

        for attempt in attempts:
            try:
                data = attempt()

                if data is None:
                    continue

                if isinstance(data, dict):
                    data = data.get(
                        "candles",
                        data.get("data", data.get("rows", []))
                    )

                if isinstance(data, (list, tuple)):
                    return list(data)

            except Exception:
                continue

    return []


# --------------------------------------------------
# INDICATORS
# --------------------------------------------------

def _ema(values, period):
    if not values:
        return 0.0

    alpha = 2.0 / (period + 1.0)
    result = values[0]

    for value in values[1:]:
        result = alpha * value + (1 - alpha) * result

    return result


def _rsi(values, period=14):
    if len(values) < period + 1:
        return 50.0

    gains = []
    losses = []

    for i in range(len(values) - period, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def _atr(candles, period=14):
    if len(candles) < 2:
        return 0.0

    values = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        )

        values.append(tr)

    if not values:
        return 0.0

    return sum(values[-period:]) / min(period, len(values))


# --------------------------------------------------
# 100 SENSOR ENGINE
# --------------------------------------------------

def _vote(direction, strength, reason):
    if direction not in ("UP", "DOWN"):
        direction = "WAIT"

    return {
        "direction": direction,
        "strength": max(0.0, min(1.0, float(strength))),
        "reason": str(reason),
    }


def _make_sensors(candles):
    closes = [c["close"] for c in candles]
    opens = [c["open"] for c in candles]
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]

    last = candles[-1]
    previous = candles[-2]

    price = closes[-1]
    body = last["close"] - last["open"]
    candle_range = max(last["high"] - last["low"], 1e-12)

    body_ratio = abs(body) / candle_range
    upper_wick = last["high"] - max(last["open"], last["close"])
    lower_wick = min(last["open"], last["close"]) - last["low"]

    ema9 = _ema(closes[-40:], 9)
    ema21 = _ema(closes[-60:], 21)
    ema5 = _ema(closes[-30:], 5)
    ema13 = _ema(closes[-40:], 13)

    rsi = _rsi(closes, 14)
    atr = _atr(candles, 14)

    changes = [
        closes[i] - closes[i - 1]
        for i in range(max(1, len(closes) - 10), len(closes))
    ]

    momentum = sum(changes)
    short_momentum = sum(changes[-3:])

    macd_fast = _ema(closes[-40:], 12)
    macd_slow = _ema(closes[-40:], 26)
    macd = macd_fast - macd_slow

    recent_high = max(highs[-11:-1])
    recent_low = min(lows[-11:-1])

    previous_high = max(highs[-21:-11])
    previous_low = min(lows[-21:-11])

    average_range = statistics.mean(
        [max(h - l, 1e-12) for h, l in zip(highs[-15:], lows[-15:])]
    )

    trend_value = ema9 - ema21
    fast_trend = ema5 - ema13

    # Sensor direction scores:
    # positive = UP, negative = DOWN
    features = [
        trend_value,
        fast_trend,
        momentum,
        short_momentum,
        macd,
        price - ema9,
        price - ema21,
        body,
        last["close"] - previous["close"],
        (last["close"] - last["open"]) / candle_range,
    ]

    sensors = []

    def add_family(family, values, reasons):
        for i in range(10):
            value = values[i]
            direction = "UP" if value > 0 else "DOWN" if value < 0 else "WAIT"
            strength = min(1.0, abs(value))

            sensors.append({
                "family": family,
                "sensor": family + "_" + str(i + 1),
                **_vote(direction, strength, reasons[i]),
            })

    # 1. TREND
    trend_values = [
        trend_value,
        fast_trend,
        price - ema9,
        price - ema21,
        ema9 - _ema(closes[-60:], 15),
        ema21 - _ema(closes[-80:], 30),
        closes[-1] - closes[-5],
        closes[-1] - closes[-8],
        closes[-1] - closes[-13],
        closes[-1] - closes[-20],
    ]

    add_family("trend", trend_values, ["EMA trend"] * 10)

    # 2. MOMENTUM
    momentum_values = [
        momentum,
        short_momentum,
        closes[-1] - closes[-3],
        closes[-1] - closes[-4],
        closes[-1] - closes[-6],
        closes[-1] - closes[-9],
        closes[-1] - closes[-12],
        closes[-1] - closes[-15],
        body,
        previous["close"] - previous["open"],
    ]

    add_family("momentum", momentum_values, ["Price momentum"] * 10)

    # 3. RSI
    rsi_values = [
        rsi - 50,
        rsi - 45,
        rsi - 40,
        rsi - 55,
        rsi - 60,
        rsi - 50,
        (50 - rsi) * -1,
        rsi - 48,
        rsi - 52,
        rsi - 50,
    ]

    add_family("rsi", rsi_values, ["RSI condition"] * 10)

    # 4. MACD
    macd_values = [
        macd,
        macd * 1.2,
        macd * 0.8,
        macd + trend_value,
        macd + fast_trend,
        macd + momentum * 0.1,
        macd - (ema21 - ema9),
        macd + (price - ema9),
        macd + (price - ema21),
        macd + short_momentum * 0.1,
    ]

    add_family("macd", macd_values, ["MACD direction"] * 10)

    # 5. BREAKOUT
    breakout_values = [
        price - recent_high,
        price - recent_low,
        last["high"] - recent_high,
        last["low"] - recent_low,
        price - previous_high,
        price - previous_low,
        last["close"] - recent_high,
        last["close"] - recent_low,
        body,
        short_momentum,
    ]

    add_family("breakout", breakout_values, ["Breakout structure"] * 10)

    # 6. CANDLE
    candle_values = [
        body,
        body * body_ratio,
        lower_wick - upper_wick,
        last["close"] - last["low"] - (last["high"] - last["close"]),
        last["close"] - previous["close"],
        last["open"] - previous["open"],
        last["high"] - previous["high"],
        last["low"] - previous["low"],
        body if body_ratio > 0.55 else 0,
        body if body_ratio > 0.70 else 0,
    ]

    add_family("candle", candle_values, ["Candle confirmation"] * 10)

    # 7. MARKET STRUCTURE
    structure_values = [
        price - previous_high,
        price - previous_low,
        recent_high - previous_high,
        recent_low - previous_low,
        highs[-1] - highs[-3],
        lows[-1] - lows[-3],
        highs[-1] - highs[-5],
        lows[-1] - lows[-5],
        closes[-1] - closes[-5],
        closes[-1] - closes[-10],
    ]

    add_family("structure", structure_values, ["Market structure"] * 10)

    # 8. VOLATILITY
    volatility_values = [
        body if candle_range >= average_range else 0,
        body if candle_range > average_range * 1.2 else 0,
        body if candle_range > average_range * 1.5 else 0,
        body if atr > 0 and candle_range > atr else 0,
        body if atr > 0 and candle_range < atr else 0,
        short_momentum if atr > 0 else 0,
        momentum if atr > 0 else 0,
        body if body_ratio > 0.5 else 0,
        body if body_ratio > 0.7 else 0,
        body,
    ]

    add_family("volatility", volatility_values, ["Volatility condition"] * 10)

    # 9. MEAN REVERSION
    mean_values = [
        ema9 - price,
        ema21 - price,
        _ema(closes[-20:], 10) - price,
        _ema(closes[-30:], 15) - price,
        50 - rsi,
        45 - rsi,
        55 - rsi,
        (previous["close"] - previous["open"]) * -1,
        (price - statistics.mean(closes[-10:])) * -1,
        (price - statistics.mean(closes[-20:])) * -1,
    ]

    add_family("mean_reversion", mean_values, ["Mean reversion"] * 10)

    # 10. TICK PRESSURE PROXY
    # Candle body/wick proxy only; not actual order-book data.
    pressure = (body / candle_range) if candle_range else 0

    pressure_values = [
        pressure,
        pressure * 1.2,
        pressure * 0.8,
        lower_wick - upper_wick,
        body,
        last["close"] - previous["close"],
        short_momentum,
        momentum,
        (last["close"] - last["low"]) - (last["high"] - last["close"]),
        body if body_ratio > 0.6 else 0,
    ]

    add_family("tick_pressure", pressure_values, ["Candle pressure proxy"] * 10)

    return sensors, {
        "rsi": round(rsi, 2),
        "ema9": ema9,
        "ema21": ema21,
        "macd": macd,
        "atr": atr,
        "body_ratio": round(body_ratio, 3),
        "candle_range": candle_range,
        "average_range": average_range,
        "recent_high": recent_high,
        "recent_low": recent_low,
        "price": price,
    }


# --------------------------------------------------
# ASSET ANALYSIS
# --------------------------------------------------

def analyse_asset(
    asset,
    feed,
    period=60,
    min_candles=35,
    min_agreement=65,
    min_confidence=65,
):
    raw = _get_candles(feed, asset, period)

    candles = []

    for row in raw:
        candle = _normalize_candle(row)

        if candle:
            candles.append(candle)

    candles.sort(key=lambda x: x["timestamp"])

    # Remove duplicate timestamps.
    unique = {}

    for candle in candles:
        unique[candle["timestamp"]] = candle

    candles = list(unique.values())

    # Remove current forming candle.
    current_bucket = int(time.time() // period) * period

    if candles and candles[-1]["timestamp"] >= current_bucket:
        candles = [
            c for c in candles
            if c["timestamp"] < current_bucket
        ]

    if len(candles) < min_candles:
        return {
            "asset": asset,
            "symbol": asset,
            "direction": "WAIT",
            "signal": "WAIT",
            "action": "WAIT",
            "confidence": 0,
            "agreement": 0,
            "sensor_count": SENSOR_COUNT,
            "ready": False,
            "reason": "NOT ENOUGH CLOSED CANDLES",
            "candles": len(candles),
            "engine": ENGINE_NAME,
        }

    sensors, indicators = _make_sensors(candles)

    up = 0
    down = 0
    weighted_up = 0.0
    weighted_down = 0.0

    family_votes = {}

    for sensor in sensors:
        family = sensor["family"]
        family_votes.setdefault(family, {"UP": 0, "DOWN": 0, "WAIT": 0})

        direction = sensor["direction"]
        strength = sensor["strength"]

        family_votes[family][direction] += 1

        if direction == "UP":
            up += 1
            weighted_up += 0.5 + strength

        elif direction == "DOWN":
            down += 1
            weighted_down += 0.5 + strength

    total = up + down

    if total == 0:
        return {
            "asset": asset,
            "symbol": asset,
            "direction": "WAIT",
            "signal": "WAIT",
            "action": "WAIT",
            "confidence": 0,
            "agreement": 0,
            "sensor_count": SENSOR_COUNT,
            "ready": True,
            "reason": "NO DIRECTIONAL CONSENSUS",
            "engine": ENGINE_NAME,
            "votes": {"UP": up, "DOWN": down},
            "family_votes": family_votes,
        }

    if up > down:
        direction = "UP"
        agreement = (up / total) * 100
        confidence = (weighted_up / (weighted_up + weighted_down)) * 100

    elif down > up:
        direction = "DOWN"
        agreement = (down / total) * 100
        confidence = (weighted_down / (weighted_up + weighted_down)) * 100

    else:
        direction = "WAIT"
        agreement = 50
        confidence = 50

    # Candle confirmation.
    last = candles[-1]
    previous = candles[-2]

    candle_up = last["close"] > last["open"]
    candle_down = last["close"] < last["open"]

    confirmation = (
        candle_up if direction == "UP"
        else candle_down if direction == "DOWN"
        else False
    )

    # Avoid extreme RSI entries.
    rsi = indicators["rsi"]

    overextended = (
        (direction == "UP" and rsi >= 78)
        or (direction == "DOWN" and rsi <= 22)
    )

    # Avoid weak candle bodies.
    weak_candle = indicators["body_ratio"] < 0.20

    # Avoid extremely quiet markets.
    tiny_range = (
        indicators["average_range"] > 0
        and indicators["candle_range"] < indicators["average_range"] * 0.25
    )

    valid = (
        direction in ("UP", "DOWN")
        and agreement >= min_agreement
        and confidence >= min_confidence
        and confirmation
        and not overextended
        and not weak_candle
        and not tiny_range
    )

    if not valid:
        final_direction = "WAIT"
        action = "WAIT"

        if not confirmation:
            reason = "CANDLE NOT CONFIRMED"
        elif overextended:
            reason = "RSI EXTENDED"
        elif weak_candle:
            reason = "WEAK CANDLE"
        elif tiny_range:
            reason = "LOW VOLATILITY"
        elif agreement < min_agreement:
            reason = "LOW SENSOR AGREEMENT"
        else:
            reason = "CONFIDENCE BELOW THRESHOLD"

    else:
        final_direction = direction
        action = "CALL" if direction == "UP" else "PUT"
        reason = "100 SENSOR CONSENSUS + CANDLE CONFIRMATION"

    return {
        "asset": asset,
        "symbol": asset,
        "direction": final_direction,
        "signal": final_direction,
        "action": action,
        "confidence": round(confidence, 2),
        "agreement": round(agreement, 2),
        "sensor_count": SENSOR_COUNT,
        "ready": True,
        "reason": reason,
        "engine": ENGINE_NAME,
        "votes": {
            "UP": up,
            "DOWN": down,
            "WAIT": SENSOR_COUNT - up - down,
        },
        "family_votes": family_votes,
        "indicators": {
            "rsi": indicators["rsi"],
            "ema9": round(indicators["ema9"], 8),
            "ema21": round(indicators["ema21"], 8),
            "macd": round(indicators["macd"], 8),
            "atr": round(indicators["atr"], 8),
            "body_ratio": indicators["body_ratio"],
        },
        "candle_confirmation": confirmation,
        "candles": len(candles),
        "timestamp": int(time.time()),
    }


# --------------------------------------------------
# SCAN ALL ASSETS
# --------------------------------------------------

def scan_all(
    assets=None,
    feed=None,
    period=60,
    top=300,
    include_neutral=True,
    engine="hybrid",
    **kwargs,
):
    """
    Compatible with dashboard calls:
    scan_all(assets=..., feed=..., period=60, ...)
    """

    # Backward compatibility:
    # scan_all(feed_object, assets=[...])
    if assets is not None and not isinstance(assets, (list, tuple, set)):
        possible_feed = assets
        assets = kwargs.get("assets")
        if feed is None:
            feed = possible_feed

    if feed is None:
        feed = kwargs.get("store")

    if assets is None:
        assets = []

        for method_name in ("get_assets", "assets"):
            method = getattr(feed, method_name, None)

            if callable(method):
                try:
                    assets = method()
                    break
                except Exception:
                    pass

            elif method is not None:
                assets = method
                break

    if isinstance(assets, dict):
        assets = list(assets.keys())

    assets = list(assets or [])
    assets = assets[:max(1, int(top))]

    results = []
    errors = []

    for asset in assets:
        try:
            report = analyse_asset(
                asset=asset,
                feed=feed,
                period=int(period),
            )

            if include_neutral or report["direction"] != "WAIT":
                results.append(report)

        except Exception as exc:
            errors.append({
                "asset": str(asset),
                "error": str(exc),
            })

    results.sort(
        key=lambda item: (
            item.get("direction") != "WAIT",
            item.get("confidence", 0),
            item.get("agreement", 0),
        ),
        reverse=True,
    )

    call_count = sum(
        1 for item in results
        if item.get("direction") == "UP"
    )

    put_count = sum(
        1 for item in results
        if item.get("direction") == "DOWN"
    )

    waiting = sum(
        1 for item in results
        if item.get("direction") == "WAIT"
    )

    ready = sum(
        1 for item in results
        if item.get("ready")
    )

    return {
        "engine": ENGINE_NAME,
        "engine_name": ENGINE_NAME,
        "sensor_count": SENSOR_COUNT,
        "families": FAMILIES,
        "period": int(period),
        "timeframe": "M1" if period == 60 else (
            "M5" if period == 300 else (
                "M15" if period == 900 else str(period)
            )
        ),
        "scanned": len(results),
        "ready": ready,
        "waiting": waiting,
        "call_count": call_count,
        "put_count": put_count,
        "results": results,
        "signals": [
            item for item in results
            if item.get("direction") in ("UP", "DOWN")
        ],
        "errors": errors[:20],
        "timestamp": int(time.time()),
    }


# --------------------------------------------------
# LEGACY COMPATIBILITY
# --------------------------------------------------

def scan_asset(asset, feed, period=60):
    return analyse_asset(asset, feed, period)


def analyze_asset(asset, feed, period=60):
    return analyse_asset(asset, feed, period)


def get_engine_info():
    return {
        "name": ENGINE_NAME,
        "sensor_count": SENSOR_COUNT,
        "families": FAMILIES,
        "signal_only": True,
        "auto_trading": False,
    }