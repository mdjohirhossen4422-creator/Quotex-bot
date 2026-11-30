#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Quotex OTC 10-Engine Active Hybrid Scanner
Signal-only. No automatic trading.

Engines:
1. Rule
2. Smart
3. Ensemble
4. Price Action
5. AI Sensor
6. EMA Trend
7. RSI Momentum
8. MACD
9. Bollinger Bands
10. Support / Resistance
"""

from __future__ import annotations

import argparse
import json
import math
import os
import time

from candle_store import CandleStore, PERIODS
from analysis import (
    Analysis,
    analyze,
    analyze_smart,
    analyze_ensemble,
    analyze_pa,
    analyze_discipline,
)
from payout import DEFAULT_PAYOUT

PERIOD_LABEL = {60: "M1"}
ENGINE_COUNT = 10

ENGINE_FUNCTIONS = {
    "rule": analyze,
    "smart": analyze_smart,
    "ensemble": analyze_ensemble,
    "pa": analyze_pa,
    "ai_sensor": None,
    "ema_trend": None,
    "rsi_momentum": None,
    "macd": None,
    "bollinger": None,
    "support_resistance": None,
}

# =========================================================
# BASIC HELPERS
# =========================================================

def parse_periods(spec):
    if not spec or str(spec).strip().lower() == "all":
        return list(PERIODS)

    try:
        values = [
            int(x.strip())
            for x in str(spec).split(",")
            if x.strip()
        ]
        return values or list(PERIODS)
    except ValueError:
        raise SystemExit("Invalid period list")

def entry_plan(period, last_time, now, expiry_candles=1):
    period = max(1, int(period))
    last_time = int(last_time)
    now = float(now)
    expiry_candles = max(1, int(expiry_candles))

    next_time = last_time + period
    boundary = (int(now // period) + 1) * period
    entry = max(next_time, boundary)
    expiry = entry + period * expiry_candles

    return {
        "entry_at": entry,
        "expiry_at": expiry,
        "entry_in": max(0, int(entry - now)),
        "expires_in": max(0, int(expiry - now)),
        "expiry_candles": expiry_candles,
    }

def _action(value):
    value = str(value or "").upper().strip()

    return {
        "UP": "CALL",
        "BUY": "CALL",
        "DOWN": "PUT",
        "SELL": "PUT",
    }.get(value, value)

def _number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None

def _safe_int(value, default=0):
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return default

def _candles(candles):
    """
    Candle format:
    [timestamp, open, close, high, low]
    """

    o, c, h, l = [], [], [], []

    for candle in candles:
        if len(candle) < 5:
            raise ValueError("Invalid candle format")

        timestamp = _number(candle[0])
        op = _number(candle[1])
        close = _number(candle[2])
        high = _number(candle[3])
        low = _number(candle[4])

        if None in (timestamp, op, close, high, low):
            raise ValueError("Non-finite candle value")

        if high < max(op, close):
            raise ValueError("Invalid candle high")

        if low > min(op, close):
            raise ValueError("Invalid candle low")

        if high < low:
            raise ValueError("Invalid candle range")

        o.append(op)
        c.append(close)
        h.append(high)
        l.append(low)

    return o, c, h, l

def _ema(values, period):
    if len(values) < period:
        return None

    k = 2.0 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = value * k + result * (1 - k)

    return result

def _ema_series(values, period):
    if len(values) < period:
        return [None] * len(values)

    output = [None] * (period - 1)
    value = sum(values[:period]) / period
    output.append(value)

    k = 2.0 / (period + 1)

    for item in values[period:]:
        value = item * k + value * (1 - k)
        output.append(value)

    return output

def _rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

# =========================================================
# RESULT HELPERS
# =========================================================

def _result(asset, period, candles, engine, score, reasons, values):
    if score >= 2:
        action = "CALL"
    elif score <= -2:
        action = "PUT"
    else:
        action = "NEUTRAL"

    # Heuristic strength, not a probability of winning.
    confidence = min(1.0, abs(score) / 5.0)

    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=True,
        action=action,
        score=round(abs(score) * 20),
        bull=max(0, int(math.ceil(score))),
        bear=max(0, int(math.ceil(-score))),
        reasons=reasons,
        values=values,
        note=f"{engine}: score {score:.2f}",
        engine=engine,
        confidence=confidence,
    )

def _wait(asset, period, candles, engine, required):
    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=False,
        action="NEUTRAL",
        engine=engine,
        confidence=0,
        values={
            "status": "WAIT",
            "required": required,
            "available": len(candles),
        },
        note=f"{engine.upper()} WAIT: {len(candles)}/{required} candles",
    )

# =========================================================
# ENGINE 5: AI SENSOR
# =========================================================

def analyze_ai_sensor(asset, period, candles):
    if len(candles) < 25:
        return _wait(asset, period, candles, "ai_sensor", 25)

    o, c, h, l = _candles(candles)

    score = 0.0
    reasons = []

    # Use the complete available close series.
    ema9 = _ema(c, 9)
    ema21 = _ema(c, 21)

    if ema9 is not None and ema21 is not None:
        if ema9 > ema21:
            score += 1.5
            reasons.append("EMA9 above EMA21")
        elif ema9 < ema21:
            score -= 1.5
            reasons.append("EMA9 below EMA21")

    momentum = c[-1] - c[-6]

    if momentum > 0:
        score += 1
        reasons.append("Positive 5-candle momentum")
    elif momentum < 0:
        score -= 1
        reasons.append("Negative 5-candle momentum")

    rsi_value = _rsi(c)

    if rsi_value is not None:
        if 52 <= rsi_value <= 70:
            score += 1
            reasons.append("RSI bullish zone")
        elif 30 <= rsi_value <= 48:
            score -= 1
            reasons.append("RSI bearish zone")
        elif rsi_value < 25:
            score += 0.5
            reasons.append("RSI oversold")
        elif rsi_value > 75:
            score -= 0.5
            reasons.append("RSI overbought")

    span = h[-1] - l[-1]
    body = c[-1] - o[-1]
    strength = abs(body) / span if span > 0 else 0

    if strength >= 0.55 and body != 0:
        score += 1 if body > 0 else -1
        reasons.append("Strong candle body")

    if c[-1] > max(h[-6:-1]):
        score += 0.5
        reasons.append("Recent high breakout")
    elif c[-1] < min(l[-6:-1]):
        score -= 0.5
        reasons.append("Recent low breakdown")

    return _result(
        asset, period, candles, "ai_sensor",
        score, reasons,
        {
            "ema9": ema9,
            "ema21": ema21,
            "rsi": rsi_value,
            "momentum": momentum,
            "body_strength": strength,
        },
    )

# =========================================================
# ENGINE 6: EMA TREND
# =========================================================

def analyze_ema_trend(asset, period, candles):
    if len(candles) < 52:
        return _wait(asset, period, candles, "ema_trend", 52)

    _, c, _, _ = _candles(candles)

    ema9 = _ema(c, 9)
    ema21 = _ema(c, 21)
    ema50 = _ema(c, 50)

    previous_ema9 = _ema(c[:-1], 9)
    previous_ema21 = _ema(c[:-1], 21)

    score = 0.0
    reasons = []

    if ema9 > ema21 > ema50:
        score += 3
        reasons.append("EMA 9/21/50 bullish alignment")
    elif ema9 < ema21 < ema50:
        score -= 3
        reasons.append("EMA 9/21/50 bearish alignment")

    if c[-1] > ema50:
        score += 1
        reasons.append("Price above EMA50")
    elif c[-1] < ema50:
        score -= 1
        reasons.append("Price below EMA50")

    if (
        previous_ema9 is not None
        and previous_ema21 is not None
    ):
        if ema9 > previous_ema9 and ema21 > previous_ema21:
            score += 0.5
            reasons.append("EMA slopes rising")
        elif ema9 < previous_ema9 and ema21 < previous_ema21:
            score -= 0.5
            reasons.append("EMA slopes falling")

    return _result(
        asset, period, candles, "ema_trend",
        score, reasons,
        {
            "ema9": ema9,
            "ema21": ema21,
            "ema50": ema50,
        },
    )

# =========================================================
# ENGINE 7: RSI MOMENTUM
# =========================================================

def analyze_rsi_momentum(asset, period, candles):
    if len(candles) < 20:
        return _wait(asset, period, candles, "rsi_momentum", 20)

    _, c, _, _ = _candles(candles)

    current_rsi = _rsi(c)
    previous_rsi = _rsi(c[:-1])

    score = 0.0
    reasons = []

    if current_rsi is not None:
        if 52 <= current_rsi <= 68:
            score += 2
            reasons.append("RSI bullish momentum")
        elif 32 <= current_rsi <= 48:
            score -= 2
            reasons.append("RSI bearish momentum")
        elif current_rsi < 25:
            score += 1
            reasons.append("RSI deeply oversold")
        elif current_rsi > 75:
            score -= 1
            reasons.append("RSI deeply overbought")

    if previous_rsi is not None and current_rsi is not None:
        if current_rsi > previous_rsi + 1:
            score += 0.5
            reasons.append("RSI rising")
        elif current_rsi < previous_rsi - 1:
            score -= 0.5
            reasons.append("RSI falling")

    return _result(
        asset, period, candles, "rsi_momentum",
        score, reasons,
        {
            "rsi": current_rsi,
            "previous_rsi": previous_rsi,
        },
    )

# =========================================================
# ENGINE 8: MACD
# =========================================================

def analyze_macd(asset, period, candles):
    # 34 candles are needed to form a 9-period signal
    # from the valid MACD series.
    if len(candles) < 34:
        return _wait(asset, period, candles, "macd", 34)

    _, c, _, _ = _candles(candles)

    fast = _ema_series(c, 12)
    slow = _ema_series(c, 26)

    macd_line = [
        None if a is None or b is None else a - b
        for a, b in zip(fast, slow)
    ]

    valid_macd = [
        value for value in macd_line
        if value is not None
    ]

    valid_signal = _ema_series(valid_macd, 9)

    signal_line = (
        [None] * (len(macd_line) - len(valid_signal))
        + valid_signal
    )

    index = len(c) - 1

    if (
        macd_line[index] is None
        or signal_line[index] is None
    ):
        return _wait(asset, period, candles, "macd", 34)

    histogram = macd_line[index] - signal_line[index]

    previous_histogram = 0.0

    if (
        index > 0
        and macd_line[index - 1] is not None
        and signal_line[index - 1] is not None
    ):
        previous_histogram = (
            macd_line[index - 1]
            - signal_line[index - 1]
        )

    score = 0.0
    reasons = []

    if histogram > 0:
        score += 2
        reasons.append("MACD above signal")
    elif histogram < 0:
        score -= 2
        reasons.append("MACD below signal")

    if histogram > previous_histogram:
        score += 0.5
        reasons.append("MACD histogram rising")
    elif histogram < previous_histogram:
        score -= 0.5
        reasons.append("MACD histogram falling")

    return _result(
        asset, period, candles, "macd",
        score, reasons,
        {
            "macd": macd_line[index],
            "macd_signal": signal_line[index],
            "histogram": histogram,
        },
    )

# =========================================================
# ENGINE 9: BOLLINGER BANDS
# =========================================================

def analyze_bollinger(asset, period, candles):
    if len(candles) < 22:
        return _wait(asset, period, candles, "bollinger", 22)

    _, c, _, _ = _candles(candles)

    window = c[-20:]
    middle = sum(window) / 20

    variance = sum(
        (value - middle) ** 2
        for value in window
    ) / 20

    standard_deviation = math.sqrt(variance)

    upper = middle + 2 * standard_deviation
    lower = middle - 2 * standard_deviation

    score = 0.0
    reasons = []

    if c[-1] < lower:
        score += 2
        reasons.append("Close below lower Bollinger band")
    elif c[-1] > upper:
        score -= 2
        reasons.append("Close above upper Bollinger band")
    elif c[-1] > middle:
        score += 1
        reasons.append("Price above Bollinger middle")
    elif c[-1] < middle:
        score -= 1
        reasons.append("Price below Bollinger middle")

    return _result(
        asset, period, candles, "bollinger",
        score, reasons,
        {
            "upper": upper,
            "middle": middle,
            "lower": lower,
            "sd": standard_deviation,
        },
    )

# =========================================================
# ENGINE 10: SUPPORT / RESISTANCE
# =========================================================

def analyze_support_resistance(asset, period, candles):
    if len(candles) < 30:
        return _wait(
            asset, period, candles,
            "support_resistance", 30
        )

    _, c, h, l = _candles(candles)

    recent_highs = h[-21:-1]
    recent_lows = l[-21:-1]

    resistance = max(recent_highs)
    support = min(recent_lows)
    price = c[-1]

    width = max(
        resistance - support,
        abs(price) * 0.00001,
    )

    score = 0.0
    reasons = []

    if price > resistance:
        score += 2
        reasons.append("Resistance breakout")
    elif price < support:
        score -= 2
        reasons.append("Support breakdown")
    elif (price - support) / width < 0.15:
        score += 1.5
        reasons.append("Price near support")
    elif (resistance - price) / width < 0.15:
        score -= 1.5
        reasons.append("Price near resistance")
    else:
        reasons.append("Price inside support/resistance range")

    return _result(
        asset, period, candles,
        "support_resistance", score, reasons,
        {
            "support": support,
            "resistance": resistance,
            "price": price,
        },
    )

# Register all ten engines.
ENGINE_FUNCTIONS.update({
    "ai_sensor": analyze_ai_sensor,
    "ema_trend": analyze_ema_trend,
    "rsi_momentum": analyze_rsi_momentum,
    "macd": analyze_macd,
    "bollinger": analyze_bollinger,
    "support_resistance": analyze_support_resistance,
})

# =========================================================
# ENGINE CONFIDENCE
# =========================================================

def _engine_confidence(result, name):
    if name == "rule":
        bull = _safe_int(getattr(result, "bull", 0))
        bear = _safe_int(getattr(result, "bear", 0))
        total = bull + bear

        return (
            min(1.0, abs(bull - bear) / total)
            if total else 0.0
        )

    value = _number(getattr(result, "confidence", None))

    if value is not None:
        if value > 1:
            value /= 100
        return max(0.0, min(1.0, value))

    bull = _safe_int(getattr(result, "bull", 0))
    bear = _safe_int(getattr(result, "bear", 0))
    total = bull + bear

    if total:
        return max(0.0, min(1.0, abs(bull - bear) / total))

    return 0.0

# =========================================================
# HYBRID ENGINE: 10 ENGINE VOTING
# =========================================================

def analyze_hybrid(
    asset,
    period,
    candles,
    confidence_threshold=0.55,
    min_agreement=3,
):
    results = {}
    errors = {}

    for name, function in ENGINE_FUNCTIONS.items():
        try:
            results[name] = function(asset, period, candles)
        except Exception as exc:
            errors[name] = str(exc)

    votes = {
        "CALL": [],
        "PUT": [],
    }

    details = {}
    ready = 0
    reasons = []

    for name in ENGINE_FUNCTIONS:
        result = results.get(name)

        if result is None:
            details[name] = {
                "action": "ERROR",
                "confidence": 0,
                "note": errors.get(name, "Engine unavailable"),
            }
            continue

        if not getattr(result, "enough", False):
            values = getattr(result, "values", None) or {}

            details[name] = {
                "action": "WAIT",
                "confidence": 0,
                "note": getattr(result, "note", ""),
                "required": values.get("required"),
                "available": values.get("available"),
            }
            continue

        ready += 1

        action = _action(getattr(result, "action", "NEUTRAL"))

        if action not in ("CALL", "PUT"):
            action = "NEUT
:::