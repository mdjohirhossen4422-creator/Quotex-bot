#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT 100 AI ULTRA
30 Scanner + 70 Confirmation
M1 completed-candle analysis.

Signal only. No auto trading.
No fake candles or fabricated market data.
"""

import math
import time
import logging

log = logging.getLogger("QX-SCAN")

PERIOD = 60
MIN_CANDLES = 8

SCANNER_TOTAL = 30
CONFIRMATION_TOTAL = 70

MIN_SCANNER_VOTES = 18
MIN_CONFIRMATION_VOTES = 42
MIN_CONFIDENCE = 0.68
MIN_MARGIN = 0.20

TARGET_PAIRS = (
    "AUDCHF_otc",
    "USDBDT_otc",
)


def number(value, default=0.0):
    try:
        result = float(value)
        if math.isfinite(result):
            return result
    except (TypeError, ValueError):
        pass
    return default


def ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2.0 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = (
            value * multiplier
            + result * (1 - multiplier)
        )

    return result


def rsi(values, period=7):
    if len(values) <= period:
        return None

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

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
        return 100.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def candle_values(candle):
    if isinstance(candle, dict):
        return (
            number(candle.get("open")),
            number(candle.get("high")),
            number(candle.get("low")),
            number(candle.get("close")),
            number(candle.get("timestamp", candle.get("time"))),
        )

    if isinstance(candle, (list, tuple)) and len(candle) >= 5:
        return (
            number(candle[0]),
            number(candle[1]),
            number(candle[2]),
            number(candle[3]),
            number(candle[4]),
        )

    return None


def get_completed_candles(store, pair):
    try:
        rows = store.get_candles(
            pair,
            limit=MIN_CANDLES + 5
        )

        if not rows:
            return []

        parsed = []

        for row in rows:
            item = candle_values(row)

            if item is None:
                continue

            o, h, l, c, stamp = item

            if min(o, h, l, c) <= 0:
                continue

            if h < max(o, c) or l > min(o, c):
                continue

            if h < l:
                continue

            parsed.append({
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "timestamp": stamp,
            })

        parsed.sort(key=lambda x: x["timestamp"])

        # Keep only completed candles.
        now = time.time()

        completed = [
            c for c in parsed
            if c["timestamp"] > 0
            and c["timestamp"] + PERIOD <= now
        ]

        # Reject large gaps between candles.
        if len(completed) >= 2:
            recent = completed[-MIN_CANDLES:]

            for previous, current in zip(
                recent,
                recent[1:]
            ):
                if current["timestamp"] - previous["timestamp"] > 120:
                    return []

        return completed[-MIN_CANDLES:]

    except Exception:
        log.exception("Candle read failed for %s", pair)
        return []


def scanner_votes(candles):
    closes = [c["close"] for c in candles]
    opens = [c["open"] for c in candles]
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]

    up = 0
    down = 0

    fast = ema(closes, 3)
    slow = ema(closes, 5)
    current_rsi = rsi(closes, 7)

    # 1-8: Candle direction
    for c in candles:
        if c["close"] > c["open"]:
            up += 1
        elif c["close"] < c["open"]:
            down += 1

    # 9-14: EMA trend
    if fast is not None and slow is not None:
        if fast > slow:
            up += 6
        elif fast < slow:
            down += 6

    # 15-20: RSI momentum
    if current_rsi is not None:
        if 50 < current_rsi < 75:
            up += 6
        elif 25 < current_rsi < 50:
            down += 6

    # 21-24: Recent highs/lows
    if closes[-1] > highs[-2]:
        up += 4
    elif closes[-1] < lows[-2]:
        down += 4

    # 25-27: Short-term momentum
    if closes[-1] > closes[-3]:
        up += 3
    elif closes[-1] < closes[-3]:
        down += 3

    # 28-30: Candle body strength
    body = closes[-1] - opens[-1]
    candle_range = highs[-1] - lows[-1]

    if candle_range > 0:
        strength = abs(body) / candle_range

        if strength >= 0.60:
            if body > 0:
                up += 3
            elif body < 0:
                down += 3

    return up, down, current_rsi


def confirmation_votes(candles):
    closes = [c["close"] for c in candles]
    opens = [c["open"] for c in candles]
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]

    up = 0
    down = 0

    # Trend consistency
    rising = sum(
        closes[i] > closes[i - 1]
        for i in range(1, len(closes))
    )

    falling = 7 - rising

    if rising >= 5:
        up += 15
    elif falling >= 5:
        down += 15

    # EMA confirmation
    e3 = ema(closes, 3)
    e5 = ema(closes, 5)

    if e3 is not None and e5 is not None:
        if e3 > e5 and closes[-1] > e3:
            up += 15
        elif e3 < e5 and closes[-1] < e3:
            down += 15

    # Breakout confirmation
    previous_high = max(highs[:-1])
    previous_low = min(lows[:-1])

    if closes[-1] > previous_high:
        up += 15
    elif closes[-1] < previous_low:
        down += 15

    # Candle structure
    body = closes[-1] - opens[-1]
    candle_range = highs[-1] - lows[-1]

    if candle_range > 0:
        ratio = abs(body) / candle_range

        if ratio >= 0.55:
            if body > 0:
                up += 15
            elif body < 0:
                down += 15

    # Overall price direction
    if closes[-1] > closes[0]:
        up += 10
    elif closes[-1] < closes[0]:
        down += 10

    return up, down


def analyze_pair(pair, store):
    result = {
        "pair": pair,
        "signal": "WAIT",
        "direction": "WAIT",
        "status": "WAIT",
        "confidence": 0,
        "scanner_up": 0,
        "scanner_down": 0,
        "confirmation_up": 0,
        "confirmation_down": 0,
        "candles": 0,
        "rsi": None,
        "reason": "Waiting for real completed M1 candles",
        "timeframe": "M1",
    }

    candles = get_completed_candles(store, pair)

    result["candles"] = len(candles)

    if len(candles) < MIN_CANDLES:
        result["reason"] = (
            "WAIT — Need 8 completed M1 candles; received "
            + str(len(candles))
        )
        return result

    scanner_up, scanner_down, current_rsi = scanner_votes(
        candles
    )

    confirm_up, confirm_down = confirmation_votes(
        candles
    )

    result.update({
        "scanner_up": scanner_up,
        "scanner_down": scanner_down,
        "confirmation_up": confirm_up,
        "confirmation_down": confirm_down,
        "rsi": round(current_rsi, 2)
        if current_rsi is not None else None,
    })

    total_up = scanner_up + confirm_up
    total_down = scanner_down + confirm_down

    total_votes = SCANNER_TOTAL + CONFIRMATION_TOTAL

    up_ratio = total_up / total_votes
    down_ratio = total_down / total_votes

    confidence = max(up_ratio, down_ratio)

    result["confidence"] = round(confidence * 100, 2)

    margin = abs(up_ratio - down_ratio)

    if (
        scanner_up >= MIN_SCANNER_VOTES
        and confirm_up >= MIN_CONFIRMATION_VOTES
        and up_ratio >= MIN_CONFIDENCE
        and margin >= MIN_MARGIN
    ):
        result.update({
            "signal": "UP",
            "direction": "UP",
            "status": "PREVIEW",
            "reason": "Scanner and confirmation votes agree",
        })

    elif (
        scanner_down >= MIN_SCANNER_VOTES
        and confirm_down >= MIN_CONFIRMATION_VOTES
        and down_ratio >= MIN_CONFIDENCE
        and margin >= MIN_MARGIN
    ):
        result.update({
            "signal": "DOWN",
            "direction": "DOWN",
            "status": "PREVIEW",
            "reason": "Scanner and confirmation votes agree",
        })

    else:
        result["reason"] = "WAIT — Insufficient vote agreement"

    return result


def scan(assets=None, feed=None, **kwargs):
    """
    Compatibility helper for dashboard callers.
    """
    store = feed

    if store is None:
        return []

    pairs = assets or TARGET_PAIRS
    results = []

    for pair in pairs:
        try:
            results.append(analyze_pair(pair, store))
        except Exception:
            log.exception("Scan failed: %s", pair)

    return results


def scan_all(
    assets=None,
    feed=None,
    engine="hybrid",
    top=100,
    include_neutral=True,
    period=60,
):
    return scan(assets=assets, feed=feed)
