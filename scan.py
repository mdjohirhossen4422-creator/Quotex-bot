"""
QX QUANT - HIGH QUALITY AI SIGNAL ENGINE
M1 OTC | UP / DOWN / WAIT
Conservative multi-factor analysis
"""

import time
from math import isfinite

MIN_CANDLES = 8
MAX_CANDLES = 20
MIN_SCORE = 80
MIN_VOTE_MARGIN = 2
MAX_DATA_AGE = 180


def ema(values, period):
    if len(values) < period:
        return None

    alpha = 2.0 / (period + 1.0)
    result = float(values[0])

    for value in values[1:]:
        result = alpha * float(value) + (1-alpha) * result

    return result


def rsi(values, period=7):
    if len(values) <= period:
        return 50.0

    changes = [
        values[i] - values[i-1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]

    gains = [max(x, 0) for x in recent]
    losses = [max(-x, 0) for x in recent]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss <= 1e-15:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


def wait_result(reason, confidence=0, candles=0):
    return {
        "signal": "WAIT",
        "confidence": int(confidence),
        "risk_level": "HIGH",
        "strength": "WAIT",
        "reason": reason,
        "candles": candles
    }


def valid_candle(c):
    try:
        timestamp = int(c["timestamp"])

        o = float(c["open"])
        h = float(c["high"])
        low = float(c["low"])
        close = float(c["close"])

        values = [o, h, low, close]

        if timestamp <= 0:
            return False

        if not all(isfinite(x) for x in values):
            return False

        if min(values) <= 0:
            return False

        if h < max(o, low, close):
            return False

        if low > min(o, h, close):
            return False

        return True

    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def analyze_pair(candles):

    if not isinstance(candles, (list, tuple)):
        return wait_result("Invalid candle data")

    # Remove invalid candles and duplicate timestamps
    unique = {}

    for candle in candles:
        if valid_candle(candle):
            unique[int(candle["timestamp"])] = candle

    rows = [
        unique[t]
        for t in sorted(unique)
    ]

    if len(rows) < MIN_CANDLES:
        return wait_result(
            f"Need {MIN_CANDLES} completed candles; got {len(rows)}",
            candles=len(rows)
        )

    rows = rows[-MAX_CANDLES:]

    # Require continuous M1 candles
    recent = rows[-MIN_CANDLES:]

    for i in range(1, len(recent)):
        gap = (
            int(recent[i]["timestamp"])
            - int(recent[i-1]["timestamp"])
        )

        if gap != 60:
            return wait_result(
                "M1 candle gap detected",
                candles=len(rows)
            )

    # Require fresh data
    latest_time = int(rows[-1]["timestamp"])
    age = int(time.time()) - latest_time

    if age < 0:
        return wait_result("Future candle timestamp")

    if age > MAX_DATA_AGE:
        return wait_result(
            f"Data stale: {age} seconds old",
            candles=len(rows)
        )

    opens = [float(c["open"]) for c in rows]
    highs = [float(c["high"]) for c in rows]
    lows = [float(c["low"]) for c in rows]
    closes = [float(c["close"]) for c in rows]

    ranges = [
        max(h-l, 1e-12)
        for h, l in zip(highs, lows)
    ]

    if len(set(closes[-8:])) < 3:
        return wait_result(
            "Market too flat",
            candles=len(rows)
        )

    # Volatility filter
    recent_ranges = sorted(ranges[-8:])
    median_range = recent_ranges[4]

    if median_range <= 0:
        return wait_result("Invalid volatility")

    if ranges[-1] > median_range * 3:
        return wait_result(
            "Abnormal volatility spike",
            candles=len(rows)
        )

    # Indicators
    fast_ema = ema(closes, 5)
    slow_ema = ema(closes, 13)
    current_rsi = rsi(closes, 7)

    last = rows[-1]

    body = closes[-1] - opens[-1]
    candle_range = ranges[-1]

    body_ratio = abs(body) / candle_range

    upper_wick = (
        highs[-1] - max(opens[-1], closes[-1])
    )

    lower_wick = (
        min(opens[-1], closes[-1]) - lows[-1]
    )

    upper_ratio = max(0, upper_wick) / candle_range
    lower_ratio = max(0, lower_wick) / candle_range

    up = 0
    down = 0
    reasons = []

    # 1. EMA Trend
    if fast_ema > slow_ema:
        up += 2
        reasons.append("EMA bullish trend")

    elif fast_ema < slow_ema:
        down += 2
        reasons.append("EMA bearish trend")

    # 2. Momentum
    momentum = closes[-1] - closes[-4]

    if momentum > 0:
        up += 1
        reasons.append("Positive momentum")

    elif momentum < 0:
        down += 1
        reasons.append("Negative momentum")

    # 3. RSI confirmation
    if 52 <= current_rsi <= 68:
        up += 1
        reasons.append("RSI bullish")

    elif 32 <= current_rsi <= 48:
        down += 1
        reasons.append("RSI bearish")

    # 4. Candle strength
    if body_ratio >= 0.50:

        if body > 0:
            up += 1
            reasons.append("Strong bullish candle")

        elif body < 0:
            down += 1
            reasons.append("Strong bearish candle")

    # 5. Breakout
    previous_high = max(highs[-6:-1])
    previous_low = min(lows[-6:-1])

    if closes[-1] > previous_high:
        up += 2
        reasons.append("Bullish breakout")

    elif closes[-1] < previous_low:
        down += 2
        reasons.append("Bearish breakdown")

    # 6. Rejection wick protection
    if up > down and upper_ratio > 0.58:
        return wait_result(
            "Upper wick rejection risk",
            candles=len(rows)
        )

    if down > up and lower_ratio > 0.58:
        return wait_result(
            "Lower wick rejection risk",
            candles=len(rows)
        )

    # 7. Overbought / oversold protection
    if up > down and current_rsi >= 75:
        return wait_result(
            "RSI overbought - avoid chasing",
            candles=len(rows)
        )

    if down > up and current_rsi <= 25:
        return wait_result(
            "RSI oversold - avoid chasing",
            candles=len(rows)
        )

    # 8. Agreement check
    if up == down:
        return wait_result(
            "No clear direction",
            candles=len(rows)
        )

    winning = max(up, down)
    losing = min(up, down)

    margin = winning - losing
    score = round(winning / (up + down) * 100)

    direction = "UP" if up > down else "DOWN"

    if margin < MIN_VOTE_MARGIN:
        return wait_result(
            "Indicator disagreement",
            score,
            len(rows)
        )

    if score < MIN_SCORE:
        return wait_result(
            "Confidence below required level",
            score,
            len(rows)
        )

    if winning < 4:
        return wait_result(
            "Not enough independent confirmations",
            score,
            len(rows)
        )

    # Latest candle must confirm direction
    if direction == "UP" and closes[-1] <= opens[-1]:
        return wait_result(
            "Latest candle does not confirm UP",
            score,
            len(rows)
        )

    if direction == "DOWN" and closes[-1] >= opens[-1]:
        return wait_result(
            "Latest candle does not confirm DOWN",
            score,
            len(rows)
        )

    # Final approved signal
    return {
        "signal": direction,
        "confidence": score,
        "risk_level": "MEDIUM",
        "strength": "HIGH" if score >= 90 else "GOOD",
        "reason": ", ".join(reasons),
        "candle_timestamp": latest_time,
        "candles": len(rows),
        "rsi": round(current_rsi, 2),
        "risk_filter": "PASSED"
    }
