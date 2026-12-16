#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA
30 Scanner + 70 Confirmation Technical Consensus

M1 OTC signal scanner.
Signal-only. No broker login or auto trading.

IMPORTANT:
100 sensors are deterministic technical rules,
not 100 trained AI models.
Confidence is a technical score, not win probability.
"""

from __future__ import annotations

import math
import statistics
import time

from typing import Any


ENGINE_NAME = "30+70 ADAPTIVE CONSENSUS"

SCANNER_COUNT = 30
CONFIRMATION_COUNT = 70
SENSOR_COUNT = 100

DEFAULT_PERIOD = 60
MIN_CANDLES = 40

MIN_SCANNER_AGREEMENT = 0.55
MIN_CONFIRMATION_AGREEMENT = 0.58
MIN_FINAL_CONFIDENCE = 0.60


# ============================================================
# DATA HELPERS
# ============================================================

def number(value, default=0.0):
    try:
        result = float(value)

        if math.isfinite(result):
            return result

    except (TypeError, ValueError, OverflowError):
        pass

    return default


def candle_value(candle, key, index, default=0.0):

    if isinstance(candle, dict):
        return number(candle.get(key), default)

    if isinstance(candle, (list, tuple)) and len(candle) > index:
        return number(candle[index], default)

    return default


def normalize_candles(rows):

    output = []

    for row in rows or []:

        if isinstance(row, dict):

            ts = (
                row.get("timestamp")
                or row.get("time")
                or row.get("ts")
            )

            op = number(row.get("open"))
            cl = number(row.get("close"))
            hi = number(row.get("high"))
            lo = number(row.get("low"))

        elif isinstance(row, (list, tuple)) and len(row) >= 5:

            ts = row[0]
            op = number(row[1])
            cl = number(row[2])
            hi = number(row[3])
            lo = number(row[4])

        else:
            continue

        if not all((op > 0, cl > 0, hi > 0, lo > 0)):
            continue

        output.append({
            "timestamp": number(ts),
            "open": op,
            "close": cl,
            "high": max(hi, op, cl),
            "low": min(lo, op, cl)
        })

    output.sort(key=lambda x: x["timestamp"])

    # Remove duplicate timestamps.
    unique = {}

    for row in output:
        unique[row["timestamp"]] = row

    return list(unique.values())


def ema(values, period):

    if not values:
        return []

    alpha = 2.0 / (period + 1.0)

    result = [values[0]]

    for value in values[1:]:
        result.append(
            alpha * value + (1 - alpha) * result[-1]
        )

    return result


def rsi(values, period=14):

    if len(values) <= period:
        return 50.0

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]

        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    avg_gain = statistics.mean(gains[:period])
    avg_loss = statistics.mean(losses[:period])

    for i in range(period, len(gains)):

        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100.0 - (100.0 / (1.0 + rs))


def macd(values):

    fast = ema(values, 12)
    slow = ema(values, 26)

    line = [
        fast[i] - slow[i]
        for i in range(len(values))
    ]

    signal = ema(line, 9)

    return line[-1], signal[-1]


def atr(candles, period=14):

    if len(candles) < 2:
        return 0.0

    ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        ranges.append(tr)

    return statistics.mean(ranges[-period:])


def clamp(value, low=0.0, high=1.0):
    return max(low, min(high, value))


# ============================================================
# TECHNICAL MARKET CONTEXT
# ============================================================

def market_context(candles):

    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    last = candles[-1]

    current = closes[-1]
    previous = closes[-2]

    fast = ema(closes, 9)
    medium = ema(closes, 21)
    slow = ema(closes, 34)

    rsi_value = rsi(closes, 14)

    macd_line, macd_signal = macd(closes)

    volatility = atr(candles, 14)

    average_range = statistics.mean([
        highs[i] - lows[i]
        for i in range(max(0, len(candles) - 14), len(candles))
    ])

    momentum = (
        current - closes[-6]
        if len(closes) >= 6
        else current - previous
    )

    trend = fast[-1] - slow[-1]

    recent_high = max(highs[-20:-1])
    recent_low = min(lows[-20:-1])

    candle_range = max(
        last["high"] - last["low"],
        1e-12
    )

    body = last["close"] - last["open"]

    body_ratio = abs(body) / candle_range

    upper_wick = (
        last["high"] - max(last["open"], last["close"])
    )

    lower_wick = (
        min(last["open"], last["close"]) - last["low"]
    )

    return {
        "closes": closes,
        "opens": opens,
        "highs": highs,
        "lows": lows,

        "price": current,
        "previous": previous,

        "ema9": fast[-1],
        "ema21": medium[-1],
        "ema34": slow[-1],

        "trend": trend,
        "momentum": momentum,

        "rsi": rsi_value,

        "macd": macd_line,
        "macd_signal": macd_signal,

        "atr": volatility,
        "average_range": average_range,

        "recent_high": recent_high,
        "recent_low": recent_low,

        "body": body,
        "body_ratio": body_ratio,

        "upper_wick": upper_wick,
        "lower_wick": lower_wick,

        "range": candle_range
    }


# ============================================================
# 30 PRIMARY SCANNERS
# ============================================================

def scanner_votes(c):

    votes = []

    def add(condition):
        votes.append(1 if condition else -1 if condition is False else 0)

    # Trend sensors: 1-6
    add(c["ema9"] > c["ema21"])
    add(c["ema21"] > c["ema34"])
    add(c["price"] > c["ema9"])
    add(c["price"] > c["ema21"])
    add(c["trend"] > 0)
    add(c["trend"] > c["trend"] * 0 + 0)

    # Momentum sensors: 7-12
    add(c["momentum"] > 0)
    add(c["momentum"] > 0 and c["price"] > c["previous"])
    add(c["momentum"] < 0 and c["price"] < c["previous"])
    add(c["price"] > c["closes"][-4])
    add(c["price"] > c["closes"][-8])
    add(c["price"] < c["closes"][-8])

    # RSI sensors: 13-18
    add(c["rsi"] > 50)
    add(c["rsi"] > 55)
    add(c["rsi"] < 50)
    add(c["rsi"] < 45)
    add(45 <= c["rsi"] <= 65)
    add(35 <= c["rsi"] <= 55)

    # MACD sensors: 19-22
    add(c["macd"] > c["macd_signal"])
    add(c["macd"] > 0)
    add(c["macd"] < c["macd_signal"])
    add(c["macd"] < 0)

    # Breakout sensors: 23-26
    add(c["price"] > c["recent_high"])
    add(c["price"] < c["recent_low"])
    add(c["price"] > (c["recent_high"] + c["recent_low"]) / 2)
    add(c["price"] < (c["recent_high"] + c["recent_low"]) / 2)

    # Candle sensors: 27-30
    add(c["body"] > 0 and c["body_ratio"] > 0.55)
    add(c["body"] < 0 and c["body_ratio"] > 0.55)
    add(c["lower_wick"] > c["upper_wick"] * 1.5)
    add(c["upper_wick"] > c["lower_wick"] * 1.5)

    return votes[:SCANNER_COUNT]


# ============================================================
# 70 CONFIRMATION SENSORS
# ============================================================

def confirmation_votes(c):

    votes = []

    def repeat(condition, count=7):
        value = 1 if condition else -1 if condition is False else 0
        votes.extend([value] * count)

    # 1. Trend confirmation: 7
    repeat(c["ema9"] > c["ema21"])

    # 2. Higher trend confirmation: 7
    repeat(c["ema21"] > c["ema34"])

    # 3. Momentum confirmation: 7
    repeat(c["momentum"] > 0)

    # 4. RSI confirmation: 7
    repeat(50 < c["rsi"] < 70)

    # 5. MACD confirmation: 7
    repeat(c["macd"] > c["macd_signal"])

    # 6. Candle body confirmation: 7
    repeat(c["body"] > 0 and c["body_ratio"] > 0.45)

    # 7. Price structure confirmation: 7
    repeat(c["price"] > c["ema21"])

    # 8. Volatility confirmation: 7
    repeat(
        c["average_range"] > 0
        and c["atr"] > c["average_range"] * 0.45
        and c["body"] > 0
    )

    # 9. Recent price pressure: 7
    repeat(
        sum(
            1 for x in c["closes"][-7:]
            if x > c["price"] - max(c["atr"], 1e-12)
        ) >= 4
    )

    # 10. Mean reversion / wick confirmation: 7
    repeat(
        c["lower_wick"] > c["upper_wick"]
        and c["body"] >= 0
    )

    return votes[:CONFIRMATION_COUNT]


# ============================================================
# CONSENSUS
# ============================================================

def score_votes(votes):

    up = sum(1 for x in votes if x > 0)
    down = sum(1 for x in votes if x < 0)

    total = len(votes)

    if total == 0:
        return {
            "up": 0,
            "down": 0,
            "agreement": 0.0,
            "direction": "WAIT"
        }

    agreement = max(up, down) / total

    if up > down:
        direction = "UP"
    elif down > up:
        direction = "DOWN"
    else:
        direction = "WAIT"

    return {
        "up": up,
        "down": down,
        "agreement": round(agreement, 4),
        "direction": direction
    }


def analyze_candles(candles):

    if len(candles) < MIN_CANDLES:

        return {
            "type": "WAIT",
            "signal": "WAIT",
            "direction": "WAIT",
            "confidence": 0,
            "agreement": 0,
            "scanner_up": 0,
            "scanner_down": 0,
            "confirmation_up": 0,
            "confirmation_down": 0,
            "candles": len(candles),
            "required_candles": MIN_CANDLES,
            "reason": (
                f"Need at least {MIN_CANDLES} "
                "M1 candles"
            )
        }

    context = market_context(candles)

    primary = score_votes(
        scanner_votes(context)
    )

    confirmation = score_votes(
        confirmation_votes(context)
    )

    combined = (
        scanner_votes(context)
        + confirmation_votes(context)
    )

    final = score_votes(combined)

    confidence = (
        primary["agreement"] * 0.30
        + confirmation["agreement"] * 0.50
        + final["agreement"] * 0.20
    )

    direction = final["direction"]

    reasons = []

    if primary["direction"] != direction:
        reasons.append("Scanner disagreement")

    if confirmation["direction"] != direction:
        reasons.append("Confirmation disagreement")

    if primary["agreement"] < MIN_SCANNER_AGREEMENT:
        reasons.append("Weak scanner agreement")

    if confirmation["agreement"] < MIN_CONFIRMATION_AGREEMENT:
        reasons.append("Weak confirmation agreement")

    if confidence < MIN_FINAL_CONFIDENCE:
        reasons.append("Confidence below technical threshold")

    if direction == "WAIT":
        reasons.append("No clear direction")

    if reasons:
        signal = "WAIT"
    else:
        signal = direction

    return {
        "type": signal,
        "signal": signal,
        "direction": direction,

        "confidence": round(confidence, 4),
        "agreement": round(final["agreement"], 4),

        "scanner_up": primary["up"],
        "scanner_down": primary["down"],
        "scanner_agreement": primary["agreement"],

        "confirmation_up": confirmation["up"],
        "confirmation_down": confirmation["down"],
        "confirmation_agreement": confirmation["agreement"],

        "total_up": final["up"],
        "total_down": final["down"],

        "sensor_count": SENSOR_COUNT,
        "scanner_count": SCANNER_COUNT,
        "confirmation_count": CONFIRMATION_COUNT,

        "candles": len(candles),

        "rsi": round(context["rsi"], 2),

        "price": context["price"],
        "ema9": context["ema9"],
        "ema21": context["ema21"],
        "ema34": context["ema34"],

        "macd": context["macd"],
        "macd_signal": context["macd_signal"],

        "reasons": reasons,
        "reason": " | ".join(reasons) if reasons else "Consensus confirmed",

        "engine": ENGINE_NAME,
        "timeframe": "M1"
    }


# ============================================================
# FEED COMPATIBILITY
# ============================================================

def get_pair_candles(feed, asset, period=60, limit=200):

    if feed is None:
        return []

    if hasattr(feed, "get_candles"):

        try:
            return normalize_candles(
                feed.get_candles(
                    asset,
                    period=period,
                    limit=limit
                )
            )

        except TypeError:

            try:
                return normalize_candles(
                    feed.get_candles(asset, period, limit)
                )
            except Exception:
                pass

        except Exception:
            pass

    if hasattr(feed, "store"):

        try:
            return normalize_candles(
                feed.store.get_candles(
                    asset,
                    period=period,
                    limit=limit
                )
            )
        except Exception:
            pass

    return []


# ============================================================
# MAIN SCANNER API
# ============================================================

def scan_all(
    assets=None,
    feed=None,
    engine="hybrid",
    top=300,
    include_neutral=True,
    period=DEFAULT_PERIOD,
    **kwargs
):

    started = time.time()

    assets = list(assets or [])

    results = []

    ready = 0
    waiting = 0

    signal_count = 0
    up_count = 0
    down_count = 0

    for asset in assets:

        candles = get_pair_candles(
            feed,
            asset,
            period=period,
            limit=MAX_CANDLES if "MAX_CANDLES" in globals() else 200
        )

        analysis = analyze_candles(candles)

        analysis.update({
            "asset": asset,
            "pair": asset,
            "symbol": asset
        })

        if len(candles) >= MIN_CANDLES:
            ready += 1
        else:
            waiting += 1

        if analysis["signal"] in ("UP", "DOWN"):

            signal_count += 1

            if analysis["signal"] == "UP":
                up_count += 1
            else:
                down_count += 1

        if include_neutral or analysis["signal"] != "WAIT":
            results.append(analysis)

    results.sort(
        key=lambda row: (
            row.get("signal") != "WAIT",
            row.get("confidence", 0),
            row.get("agreement", 0)
        ),
        reverse=True
    )

    results = results[:max(1, int(top))]

    return {
        "engine": ENGINE_NAME,
        "timeframe": "M1",
        "period": int(period),

        "sensor_count": SENSOR_COUNT,
        "scanner_count": SCANNER_COUNT,
        "confirmation_count": CONFIRMATION_COUNT,

        "scanned": len(assets),
        "ready": ready,
        "waiting": waiting,

        "signal_count": signal_count,
        "up_count": up_count,
        "down_count": down_count,

        "results": results,

        "scan_meta": {
            "duration": round(time.time() - started, 3),
            "minimum_candles": MIN_CANDLES,
            "total_sensors": SENSOR_COUNT,
            "scanner_sensors": SCANNER_COUNT,
            "confirmation_sensors": CONFIRMATION_COUNT
        },

        "message": (
            "Technical scores are not win probabilities. "
            "Signal only. No auto trading."
        )
    }


def analyze(
    asset,
    feed,
    period=DEFAULT_PERIOD
):

    candles = get_pair_candles(
        feed,
        asset,
        period=period,
        limit=200
    )

    result = analyze_candles(candles)

    result["asset"] = asset
    result["pair"] = asset

    return result


if __name__ == "__main__":

    print("QUOTEX 100 AI ULTRA SCANNER")
    print("Engine:", ENGINE_NAME)
    print("Sensors:", SENSOR_COUNT)
    print("Scanner:", SCANNER_COUNT)
    print("Confirmation:", CONFIRMATION_COUNT)
    print("Minimum candles:", MIN_CANDLES)
    print("Timeframe: M1")
    print("Signal-only. No auto trading.")