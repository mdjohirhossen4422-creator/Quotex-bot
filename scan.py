#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""QX QUANT: 30 scanner + 70 confirmation rule-based M1 engine."""

import math
from statistics import mean

MIN_CANDLES = 8
MIN_SCANNER_AGREEMENT = 0.60
MIN_CONFIRMATION_AGREEMENT = 0.60
MIN_CONFIDENCE = 60.0


def normalize_candles(rows):
    result = []

    for row in rows or []:
        try:
            if isinstance(row, dict):
                t = float(row.get("timestamp", row.get("time", 0)))
                o = float(row["open"])
                h = float(row["high"])
                l = float(row["low"])
                c = float(row["close"])
            else:
                t, o, h, l, c = map(float, row[:5])

            if not all(math.isfinite(x) for x in (t, o, h, l, c)):
                continue

            if min(o, h, l, c) <= 0:
                continue

            if h < max(o, c) or l > min(o, c) or h < l:
                continue

            result.append({
                "time": t, "open": o, "high": h,
                "low": l, "close": c
            })

        except (ValueError, TypeError, KeyError, IndexError):
            continue

    unique = {x["time"]: x for x in result}
    return [unique[k] for k in sorted(unique)]


def ema(values, period):
    if not values:
        return 0.0

    k = 2.0 / (period + 1)
    result = float(values[0])

    for value in values[1:]:
        result = float(value) * k + result * (1 - k)

    return result


def calculate_rsi(values, period=7):
    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ][-period:]

    gains = [max(x, 0) for x in changes]
    losses = [abs(min(x, 0)) for x in changes]

    avg_gain = mean(gains) if gains else 0
    avg_loss = mean(losses) if losses else 0

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def vote(value, threshold=0.0):
    if value > threshold:
        return 1
    if value < -threshold:
        return -1
    return 0


def scanner_analysis(candles):
    """30 rule-based scanner checks."""

    closes = [x["close"] for x in candles]
    votes = []

    # 1-5: EMA trend
    for fast, slow in [
        (3, 5), (3, 7), (4, 6), (4, 8), (5, 8)
    ]:
        votes.append(vote(ema(closes, fast) - ema(closes, slow)))

    # 6-10: Momentum
    for period in [1, 2, 3, 4, 5]:
        votes.append(vote(closes[-1] - closes[-1 - period]))

    # 11-15: Candle direction
    for candle in candles[-5:]:
        votes.append(vote(candle["close"] - candle["open"]))

    # 16-20: Short trend
    for period in [3, 4, 5, 6, 7]:
        votes.append(vote(closes[-1] - closes[-period]))

    # 21-25: RSI
    rsi = calculate_rsi(closes, 7)

    for threshold in [48, 49, 50, 51, 52]:
        votes.append(vote(rsi - threshold, 1))

    # 26-30: Candle strength
    for candle in candles[-5:]:
        candle_range = max(
            candle["high"] - candle["low"], 1e-12
        )
        strength = (
            candle["close"] - candle["open"]
        ) / candle_range

        votes.append(vote(strength, 0.08))

    return votes, rsi


def confirmation_analysis(candles):
    """70 rule-based confirmation checks."""

    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    votes = []

    # 1-10: Trend
    trend = closes[-1] - closes[0]

    for n in range(1, 11):
        votes.append(
            vote(trend, abs(trend) * 0.01 * n)
        )

    # 11-20: EMA
    for fast, slow in [
        (2, 5), (3, 6), (3, 7), (4, 7), (4, 8),
        (2, 6), (3, 8), (5, 7), (5, 8), (2, 7)
    ]:
        votes.append(
            vote(ema(closes, fast) - ema(closes, slow))
        )

    # 21-30: RSI
    rsi = calculate_rsi(closes, 7)

    for threshold in [
        45, 46, 47, 48, 49, 51, 52, 53, 54, 55
    ]:
        votes.append(vote(rsi - threshold))

    # 31-50: Candle body strength (4 checks x 5 candles)
    for candle in candles[-5:]:
        ratio = (
            candle["close"] - candle["open"]
        ) / max(candle["high"] - candle["low"], 1e-12)

        for threshold in [-0.20, -0.05, 0.05, 0.20]:
            votes.append(vote(ratio - threshold))

    # 51-60: High/low structure
    for period in [2, 3, 4, 5, 6]:
        middle = (
            max(highs[-period:]) + min(lows[-period:])
        ) / 2

        votes.append(vote(closes[-1] - middle))
        votes.append(vote(closes[-1] - closes[-period]))

    # 61-70: Recent price pressure
    for period in [1, 2, 3, 4, 5]:
        votes.append(vote(closes[-1] - closes[-1 - period]))
        votes.append(vote(closes[-1] - opens[-period]))

    return votes


def vote_summary(votes):
    return {
        "up": sum(x > 0 for x in votes),
        "down": sum(x < 0 for x in votes),
        "neutral": sum(x == 0 for x in votes)
    }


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
            "scanner_up": 0,
            "scanner_down": 0,
            "confirmation_up": 0,
            "confirmation_down": 0,
            "rsi": 0,
            "reasons": [
                f"Need 8 completed candles; have {len(candles)}"
            ]
        }

    scanner, rsi = scanner_analysis(candles)
    confirmation = confirmation_analysis(candles)

    s = vote_summary(scanner)
    c = vote_summary(confirmation)

    scanner_up = s["up"] / 30
    scanner_down = s["down"] / 30
    confirm_up = c["up"] / 70
    confirm_down = c["down"] / 70

    signal = "WAIT"

    if (
        scanner_up >= MIN_SCANNER_AGREEMENT
        and confirm_up >= MIN_CONFIRMATION_AGREEMENT
    ):
        signal = "UP"

    elif (
        scanner_down >= MIN_SCANNER_AGREEMENT
        and confirm_down >= MIN_CONFIRMATION_AGREEMENT
    ):
        signal = "DOWN"

    if signal == "UP":
        confidence = 40 * scanner_up + 60 * confirm_up
        scanner_votes = s["up"]
        confirmation_votes = c["up"]

    elif signal == "DOWN":
        confidence = 40 * scanner_down + 60 * confirm_down
        scanner_votes = s["down"]
        confirmation_votes = c["down"]

    else:
        confidence = 0
        scanner_votes = max(s["up"], s["down"])
        confirmation_votes = max(c["up"], c["down"])

    if signal != "WAIT" and confidence < MIN_CONFIDENCE:
        signal = "WAIT"
        confidence = 0

    reasons = []

    if signal == "WAIT":
        reasons.append("Waiting for stronger agreement")
    else:
        reasons.append(f"Scanner and confirmation agree {signal}")

    if rsi >= 70:
        reasons.append("RSI high zone")
    elif rsi <= 30:
        reasons.append("RSI low zone")
    else:
        reasons.append("RSI middle zone")

    return {
        "pair": pair,
        "signal": signal,
        "direction": signal,
        "confidence": round(min(confidence, 95), 1),
        "candles": len(candles),
        "scanner_votes": scanner_votes,
        "confirmation_votes": confirmation_votes,
        "scanner_up": s["up"],
        "scanner_down": s["down"],
        "confirmation_up": c["up"],
        "confirmation_down": c["down"],
        "rsi": round(rsi, 2),
        "reasons": reasons
    }


def analyze_pair(pair, store):
    try:
        candles = store.get_candles(
            pair, 60, 300, completed_only=True
        )
        return analyze_candles(candles, pair)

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