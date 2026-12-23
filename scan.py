MIN_CANDLES = 35
MIN_SCORE = 80
STRONG_SCORE = 90


def ema(values, period):
    if len(values) < period:
        return None

    alpha = 2 / (period + 1)
    result = values[0]

    for value in values[1:]:
        result = alpha * value + (1 - alpha) * result

    return result


def rsi(values, period=7):
    if len(values) <= period:
        return 50.0

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]
    gains = [max(x, 0) for x in recent]
    losses = [max(-x, 0) for x in recent]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def analyze_pair(candles):
    candles = sorted(
        candles,
        key=lambda x: int(x["timestamp"])
    )

    # Remove duplicate timestamps.
    unique = {}
    for candle in candles:
        unique[int(candle["timestamp"])] = candle

    candles = sorted(
        unique.values(),
        key=lambda x: int(x["timestamp"])
    )

    if len(candles) < MIN_CANDLES:
        return {
            "signal": "WAIT",
            "confidence": 0,
            "reason": (
                f"Need {MIN_CANDLES} completed candles; "
                f"got {len(candles)}"
            )
        }

    # Analyze only the latest 35 candles.
    recent = candles[-MIN_CANDLES:]

    for i in range(1, len(recent)):
        gap = (
            int(recent[i]["timestamp"])
            - int(recent[i - 1]["timestamp"])
        )

        if gap != 60:
            return {
                "signal": "WAIT",
                "confidence": 0,
                "reason": "Latest 35 candles have M1 gap"
            }

    closes = [float(c["close"]) for c in recent]

    last = recent[-1]
    previous = recent[-2]

    up = 0
    down = 0
    reasons = []

    fast = ema(closes, 5)
    slow = ema(closes, 13)
    current_rsi = rsi(closes)

    momentum = closes[-1] - closes[-4]

    if fast is not None and slow is not None:
        if fast > slow:
            up += 1
            reasons.append("EMA bullish")
        elif fast < slow:
            down += 1
            reasons.append("EMA bearish")

    if momentum > 0:
        up += 1
        reasons.append("Momentum bullish")
    elif momentum < 0:
        down += 1
        reasons.append("Momentum bearish")

    if current_rsi > 55:
        up += 1
        reasons.append("RSI bullish")
    elif current_rsi < 45:
        down += 1
        reasons.append("RSI bearish")

    body = float(last["close"]) - float(last["open"])
    candle_range = max(
        float(last["high"]) - float(last["low"]),
        1e-12
    )

    if abs(body) / candle_range >= 0.45:
        if body > 0:
            up += 1
            reasons.append("Bullish candle")
        elif body < 0:
            down += 1
            reasons.append("Bearish candle")

    if float(last["close"]) > float(previous["high"]):
        up += 1
        reasons.append("Breakout up")
    elif float(last["close"]) < float(previous["low"]):
        down += 1
        reasons.append("Breakout down")

    if up == down:
        return {
            "signal": "WAIT",
            "confidence": 0,
            "reason": "No clear direction"
        }

    score = round(max(up, down) / 5 * 100)
    direction = "UP" if up > down else "DOWN"

    if score < MIN_SCORE:
        return {
            "signal": "WAIT",
            "confidence": score,
            "reason": "Agreement below minimum score"
        }

    return {
        "signal": direction,
        "confidence": score,
        "strength": (
            "STRONG" if score >= STRONG_SCORE else "GOOD"
        ),
        "reason": ", ".join(reasons),
        "candle_timestamp": int(last["timestamp"])
    }