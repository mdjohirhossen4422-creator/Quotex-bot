#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - 30 Scanner + 70 Confirmation
M1 OTC signal analysis.

These are rule-based technical checks, not 100 trained AI models.
Signals are not guaranteed predictions.
"""

import math
from statistics import mean

MIN_CANDLES = 8

# Signal filters
MIN_SCANNER_AGREEMENT = 0.60
MIN_CONFIRMATION_AGREEMENT = 0.60
MIN_CONFIDENCE = 60.0

SCANNER_CHECKS = 30
CONFIRMATION_CHECKS = 70


def ema(values, period):
    if not values:
        return 0.0

    k = 2.0 / (period + 1)
    result = float(values[0])

    for value in values[1:]:
        result = float(value) * k + result * (1 - k)

    return result


def calculate_rsi(closes, period=7):
    if len(closes) < 2:
        return 50.0

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    recent = changes[-period:]
    gains = [max(x, 0) for x in recent]
    losses = [abs(min(x, 0)) for x in recent]

    avg_gain = mean(gains) if gains else 0
    avg_loss = mean(losses) if losses else 0

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def normalize_candles(rows):
    output = []

    for row in rows:
        try:
            if isinstance(row, dict):
                timestamp = float(row.get("timestamp", 0))
                o = float(row["open"])
                h = float(row["high"])
                l = float(row["low"])
                c = float(row["close"])
                volume = float(row.get("volume", 0))
            else:
                timestamp = float(row[0])
                o = float(row[1])
                h = float(row[2])
                l = float(row[3])
                c = float(row[4])
                volume = float(row[5]) if len(row) > 5 else 0

            if not all(math.isfinite(x) for x in
                       (timestamp, o, h, l, c, volume)):
                continue

            if min(o, h, l, c) <= 0:
                continue

            if h < max(o, c) or l > min(o, c) or h < l:
                continue

            output.append({
                "time": timestamp,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": volume
            })

        except (ValueError, TypeError, KeyError, IndexError):
            continue

    output.sort(key=lambda x: x["time"])

    # Remove duplicate candle timestamps.
    unique = {}
    for candle in output:
        unique[candle["time"]] = candle

    return list(unique.values())


def direction(value, threshold=0.0):
    if value > threshold:
        return 1
    if value < -threshold:
        return -1
    return 0


def add_vote(votes, value):
    if value > 0:
        votes.append(1)
    elif value < 0:
        votes.append(-1)
    else:
        votes.append(0)


def scanner_analysis(candles):
    """30 rule-based scanner checks."""

    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    votes = []

    # 1-5: EMA trend checks
    for fast, slow in [(3, 5), (3, 7), (4, 6), (4, 8), (5, 8)]:
        add_vote(votes, direction(
            ema(closes, fast) - ema(closes, slow)
        ))

    # 6-10: Momentum checks
    for period in [1, 2, 3, 4, 5]:
        change = closes[-1] - closes[-1 - period]
        add_vote(votes, direction(change))

    # 11-15: Candle body checks
    for candle in candles[-5:]:
        add_vote(votes, direction(
            candle["close"] - candle["open"]
        ))

    # 16-20: Short trend checks
    for period in [3, 4, 5, 6, 7]:
        recent = closes[-period:]
        if len(recent) >= 2:
            add_vote(votes, direction(
                recent[-1] - recent[0]
            ))

    # 21-25: RSI checks
    rsi = calculate_rsi(closes, 7)
    rsi_values = [
        rsi - 50,
        rsi - 48,
        rsi - 52,
        rsi - 45,
        rsi - 55
    ]

    for value in rsi_values:
        add_vote(votes, direction(value, 2))

    # 26-30: Candle structure checks
    for i in range(5):
        candle = candles[-(i + 1)]
        body = candle["close"] - candle["open"]
        candle_range = max(
            candle["high"] - candle["low"], 1e-12
        )
        strength = body / candle_range
        add_vote(votes, direction(strength, 0.08))

    return votes[:SCANNER_CHECKS], rsi


def confirmation_analysis(candles):
    """70 rule-based confirmation checks."""

    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    votes = []

    # 1-10: Trend confirmation
    trend = closes[-1] - closes[0]
    for factor in range(1, 11):
        add_vote(votes, direction(trend, abs(trend) * 0.01 * factor))

    # 11-20: EMA confirmation
    for fast, slow in [
        (2, 5), (3, 6), (3, 7), (4, 7), (4, 8),
        (2, 6), (3, 8), (5, 7), (5, 8), (2, 7)
    ]:
        add_vote(votes, direction(
            ema(closes, fast) - ema(closes, slow)
        ))

    # 21-30: RSI confirmation
    rsi = calculate_rsi(closes, 7)
    for threshold in [45, 46, 47, 48, 49,
                      51, 52, 53, 54, 55]:
        add_vote(votes, direction(rsi - threshold))

    # 31-40: Candle body confirmation
    for candle in candles[-5:]:
        body = candle["close"] - candle["open"]
        candle_range = max(
            candle["high"] - candle["low"], 1e-12
        )
        ratio = body / candle_range

        for threshold in [-0.40, -0.20, -0.05,
                          0.05, 0.20, 0.40, 0.10, -0.10]:
            add_vote(votes, direction(ratio - threshold))

    # 41-50: High / low structure
    for period in [2, 3, 4, 5, 6]:
        recent_high = max(highs[-period:])
        recent_low = min(lows[-period:])
        middle = (recent_high + recent_low) / 2
        add_vote(votes, direction(closes[-1] - middle))
        add_vote(votes, direction(
            closes[-1] - closes[-period]
        ))

    # 51-60: Price location and range checks
    for period in [3, 4, 5, 6, 7]:
        recent = candles[-period:]
        upper = max(x["high"] for x in recent)
        lower = min(x["low"] for x in recent)
        center = (upper + lower) / 2

        add_vote(votes, direction(closes[-1] - center))
        add_vote(votes, direction(
            closes[-1] - mean([x["open"] for x in recent])
        ))

    # 61-70: Recent price pressure
    for period in [1, 2, 3, 4, 5]:
        change = closes[-1] - closes[-1 - period]
        add_vote(votes, direction(change))
        add_vote(votes, direction(
            closes[-1] - opens[-period]
        ))

    return votes[:CONFIRMATION_CHECKS]


def vote_summary(votes):
    up = sum(1 for x in votes if x > 0)
    down = sum(1 for x in votes if x < 0)
    neutral = len(votes) - up - down

    return {
        "up": up,
        "down": down,
        "neutral": neutral
    }


def calculate_confidence(scanner, confirmation, signal):
    if signal == "UP":
        s = sum(1 for x in scanner if x > 0)
        c = sum(1 for x in confirmation if x > 0)
    elif signal == "DOWN":
        s = sum(1 for x in scanner if x < 0)
        c = sum(1 for x in confirmation if x < 0)
    else:
        return 0.0

    scanner_ratio = s / max(len(scanner), 1)
    confirmation_ratio = c / max(len(confirmation), 1)

    # Conservative score, not a probability of winning.
    score = (
        scanner_ratio * 40 +
        confirmation_ratio * 60
    )

    return round(min(95.0, max(0.0, score)), 1)


def analyze_candles(rows, pair="UNKNOWN"):
    candles = normalize_candles(rows)

    if len(candles) < MIN_CANDLES:
        return {
            "pair": pair,
            "signal": "WAIT",
            "direction": "WAIT",
            "confidence": 0,
            "candles": len(candles),
            "scanner_votes": 0,
            "confirmation_votes": 0,
            "rsi": 0,
            "reasons": [
                f"Need {MIN_CANDLES} completed candles; "
                f"currently {len(candles)}"
            ]
        }

    scanner, rsi = scanner_analysis(candles)
    confirmation = confirmation_analysis(candles)

    s = vote_summary(scanner)
    c = vote_summary(confirmation)

    scanner_up = s["up"] / SCANNER_CHECKS
    scanner_down = s["down"] / SCANNER_CHECKS

    confirm_up = c["up"] / CONFIRMATION_CHECKS
    confirm_down = c["down"] / CONFIRMATION_CHECKS

    signal = "WAIT"
    reasons = []

    if (scanner_up >= MIN_SCANNER_AGREEMENT and
            confirm_up >= MIN_CONFIRMATION_AGREEMENT):
        signal = "UP"
        reasons.append("Scanner and confirmation agree UP")

    elif (scanner_down >= MIN_SCANNER_AGREEMENT and
          confirm_down >= MIN_CONFIRMATION_AGREEMENT):
        signal = "DOWN"
        reasons.append("Scanner and confirmation agree DOWN")

    else:
        reasons.append("Scanner agreement is not strong enough")

    confidence = calculate_confidence(
        scanner, confirmation, signal
    )

    if signal != "WAIT" and confidence < MIN_CONFIDENCE:
        signal = "WAIT"
        confidence = 0
        reasons.append("Confidence filter rejected the signal")

    if signal == "WAIT":
        reasons.append("Waiting for stronger confirmation")

    if rsi >= 70:
        reasons.append("RSI is in a high zone")
    elif rsi <= 30:
        reasons.append("RSI is in a low zone")
    else:
        reasons.append("RSI is in a middle zone")

    return {
        "pair": pair,
        "signal": signal,
        "direction": signal,
        "confidence": confidence,
        "candles": len(candles),
        "scanner_votes": (
            s["up"] if signal == "UP"
            else s["down"] if signal == "DOWN"
            else max(s["up"], s["down"])
        ),
        "confirmation_votes": (
            c["up"] if signal == "UP"
            else c["down"] if signal == "DOWN"
            else max(c["up"], c["down"])
        ),
        "scanner_up": s["up"],
        "scanner_down": s["down"],
        "confirmation_up": c["up"],
        "confirmation_down": c["down"],
        "rsi": round(rsi, 2),
        "reasons": reasons
    }


def analyze_pair(pair, store):
    """
    Compatible with dashboard.py:
    analyze_pair(pair, store)
    """

    try:
        rows = store.get_candles(
            pair,
            60,
            300,
            completed_only=True
        )

        return analyze_candles(rows, pair)

    except Exception as exc:
        return {
            "pair": pair,
            "signal": "WAIT",
            "direction": "WAIT",
            "confidence": 0,
            "candles": 0,
            "scanner_votes": 0,
            "confirmation_votes": 0,
            "rsi": 0,
            "reasons": ["Analysis error: " + str(exc)]
        }