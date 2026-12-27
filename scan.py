import time
from math import isfinite

MIN_CANDLES = 13
MAX_CANDLES = 100

MIN_SCORE = 80
MIN_VOTE_MARGIN = 2
MAX_DATA_AGE = 180

CANDLE_SECONDS = 60


def ema(values, period):
    if len(values) < period:
        return None

    alpha = 2.0 / (period + 1.0)
    result = float(values[0])

    for value in values[1:]:
        result = alpha * float(value) + (1 - alpha) * result

    return result


def rsi(values, period=7):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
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


def timestamp_of(c):
    value = c.get(
        "timestamp",
        c.get("time")
    )

    timestamp = int(value)

    if timestamp > 10_000_000_000:
        timestamp //= 1000

    return timestamp


def wait_result(reason, candles=0):
    return {
        "signal": "WAIT",
        "confidence": None,
        "risk_level": "HIGH",
        "strength": "WAIT",
        "reason": reason,
        "candles": candles
    }


def valid_candle(c):
    try:
        timestamp = timestamp_of(c)

        values = [
            float(c["open"]),
            float(c["high"]),
            float(c["low"]),
            float(c["close"])
        ]

        o, h, low, close = values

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

        if not bool(c.get("complete", True)):
            return False

        return True

    except (
        KeyError,
        TypeError,
        ValueError,
        OverflowError
    ):
        return False


def analyze_pair(candles):

    if not isinstance(candles, (list, tuple)):
        return wait_result("Invalid candle data")

    unique = {}

    for candle in candles:

        if not isinstance(candle, dict):
            continue

        if not valid_candle(candle):
            continue

        timestamp = timestamp_of(candle)

        item = dict(candle)
        item["timestamp"] = timestamp

        unique[timestamp] = item

    rows = [
        unique[t]
        for t in sorted(unique)
    ]

    if len(rows) < MIN_CANDLES:
        return wait_result(
            f"Need {MIN_CANDLES} completed candles; got {len(rows)}",
            len(rows)
        )

    rows = rows[-MAX_CANDLES:]

    # Check continuous M1 candles.
    recent = rows[-MIN_CANDLES:]

    for i in range(1, len(recent)):

        gap = (
            recent[i]["timestamp"]
            - recent[i - 1]["timestamp"]
        )

        if gap != CANDLE_SECONDS:
            return wait_result(
                "M1 candle gap detected",
                len(rows)
            )

    latest_time = rows[-1]["timestamp"]

    # Candle timestamps represent candle OPEN time.
    # Allow the latest completed candle to be up to 120 sec old.
    age = int(time.time()) - (
        latest_time + CANDLE_SECONDS
    )

    if age < -5:
        return wait_result(
            "Future candle timestamp",
            len(rows)
        )

    if age > MAX_DATA_AGE:
        return wait_result(
            f"Data stale: {age} seconds old",
            len(rows)
        )

    opens = [float(c["open"]) for c in rows]
    highs = [float(c["high"]) for c in rows]
    lows = [float(c["low"]) for c in rows]
    closes = [float(c["close"]) for c in rows]

    ranges = [
        h - low
        for h, low in zip(highs, lows)
    ]

    if len(set(closes[-8:])) < 3:
        return wait_result(
            "Market too flat",
            len(rows)
        )

    recent_ranges = sorted(ranges[-8:])

    median_range = recent_ranges[
        len(recent_ranges) // 2
    ]

    if median_range <= 0:
        return wait_result(
            "Invalid volatility",
            len(rows)
        )

    if ranges[-1] > median_range * 3:
        return wait_result(
            "Abnormal volatility spike",
            len(rows)
        )

    fast_ema = ema(closes, 5)
    slow_ema = ema(closes, 13)
    current_rsi = rsi(closes, 7)

    if (
        fast_ema is None
        or slow_ema is None
        or current_rsi is None
    ):
        return wait_result(
            "Indicator data insufficient",
            len(rows)
        )

    body = closes[-1] - opens[-1]

    candle_range = max(
        ranges[-1],
        1e-12
    )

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

    # EMA trend
    if fast_ema > slow_ema:
        up += 2
        reasons.append("EMA bullish")

    elif fast_ema < slow_ema:
        down += 2
        reasons.append("EMA bearish")

    # Momentum
    momentum = closes[-1] - closes[-4]

    if momentum > 0:
        up += 1
        reasons.append("Positive momentum")

    elif momentum < 0:
        down += 1
        reasons.append("Negative momentum")

    # RSI
    if 52 <= current_rsi <= 68:
        up += 1
        reasons.append("RSI bullish")

    elif 32 <= current_rsi <= 48:
        down += 1
        reasons.append("RSI bearish")

    # Candle body confirmation
    if body_ratio >= 0.50:

        if body > 0:
            up += 1
            reasons.append("Bullish candle")

        elif body < 0:
            down += 1
            reasons.append("Bearish candle")

    # Breakout
    previous_high = max(highs[-6:-1])
    previous_low = min(lows[-6:-1])

    if closes[-1] > previous_high:
        up += 2
        reasons.append("Bullish breakout")

    elif closes[-1] < previous_low:
        down += 2
        reasons.append("Bearish breakdown")

    # Wick rejection filters
    if up > down and upper_ratio > 0.58:
        return wait_result(
            "Upper wick rejection risk",
            len(rows)
        )

    if down > up and lower_ratio > 0.58:
        return wait_result(
            "Lower wick rejection risk",
            len(rows)
        )

    if up > down and current_rsi >= 75:
        return wait_result(
            "RSI overbought",
            len(rows)
        )

    if down > up and current_rsi <= 25:
        return wait_result(
            "RSI oversold",
            len(rows)
        )

    if up == down:
        return wait_result(
            "No clear direction",
            len(rows)
        )

    winning = max(up, down)
    losing = min(up, down)

    margin = winning - losing

    score = round(
        winning / (up + down) * 100
    )

    direction = (
        "UP" if up > down else "DOWN"
    )

    if margin < MIN_VOTE_MARGIN:
        return wait_result(
            "Indicator disagreement",
            len(rows)
        )

    if score < MIN_SCORE:
        return wait_result(
            "Confirmation below required level",
            len(rows)
        )

    if winning < 4:
        return wait_result(
            "Not enough confirmations",
            len(rows)
        )

    if direction == "UP" and closes[-1] <= opens[-1]:
        return wait_result(
            "Latest candle does not confirm UP",
            len(rows)
        )

    if direction == "DOWN" and closes[-1] >= opens[-1]:
        return wait_result(
            "Latest candle does not confirm DOWN",
            len(rows)
        )

    # Final freshness check
    if int(time.time()) - (
        latest_time + CANDLE_SECONDS
    ) > MAX_DATA_AGE:
        return wait_result(
            "Data became stale",
            len(rows)
        )

    return {
        "signal": direction,
        "confidence": score,
        "risk_level": "MEDIUM",
        "strength": (
            "HIGH" if score >= 90 else "GOOD"
        ),
        "reason": ", ".join(reasons),
        "candle_timestamp": latest_time,
        "candles": len(rows),
        "rsi": round(current_rsi, 2),
        "risk_filter": "PASSED"
    }
