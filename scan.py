import logging
import math

log = logging.getLogger("QXScanner")

MIN_CANDLES = 35
MIN_SCORE = 80
STRONG_SCORE = 90


def _parse(rows):
    candles = []

    for row in rows or []:
        try:
            if isinstance(row, dict):
                op = float(row["open"])
                cl = float(row["close"])
                hi = float(row["high"])
                lo = float(row["low"])
            else:
                # timestamp, open, close, high, low
                op = float(row[1])
                cl = float(row[2])
                hi = float(row[3])
                lo = float(row[4])

            if not all(math.isfinite(x) for x in (op, cl, hi, lo)):
                continue

            if hi < max(op, cl) or lo > min(op, cl) or hi < lo:
                continue

            candles.append({
                "open": op,
                "close": cl,
                "high": hi,
                "low": lo
            })

        except (ValueError, TypeError, KeyError, IndexError):
            continue

    return candles


def _ema(values, length):
    if len(values) < length:
        return None

    alpha = 2.0 / (length + 1)
    result = sum(values[:length]) / length

    for value in values[length:]:
        result += alpha * (value - result)

    return result


def _rsi(values, length=14):
    if len(values) <= length:
        return 50.0

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0.0) for x in changes[-length:]]
    losses = [max(-x, 0.0) for x in changes[-length:]]

    avg_gain = sum(gains) / length
    avg_loss = sum(losses) / length

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _analyze(candles):
    closes = [c["close"] for c in candles]
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]

    last = closes[-1]

    weights = {
        "ema": 20,
        "trend": 10,
        "rsi": 10,
        "macd": 10,
        "momentum": 10,
        "candle": 10,
        "mean": 5,
        "breakout": 10,
        "structure": 10,
        "volatility": 5
    }

    votes = {"UP": 0, "DOWN": 0}
    reasons = []

    def vote(name, direction, reason):
        if direction in votes:
            votes[direction] += weights[name]
            reasons.append(reason)

    # EMA alignment
    ema_fast = _ema(closes, 9)
    ema_slow = _ema(closes, 21)

    if ema_fast is not None and ema_slow is not None:
        if ema_fast > ema_slow and last > ema_fast:
            vote("ema", "UP", "EMA bullish alignment")
        elif ema_fast < ema_slow and last < ema_fast:
            vote("ema", "DOWN", "EMA bearish alignment")

    # Trend
    change = last - closes[-25]

    if change > 0:
        vote("trend", "UP", "Positive trend")
    elif change < 0:
        vote("trend", "DOWN", "Negative trend")

    # RSI
    rsi = _rsi(closes)

    if 52 <= rsi <= 68:
        vote("rsi", "UP", "Bullish RSI")
    elif 32 <= rsi <= 48:
        vote("rsi", "DOWN", "Bearish RSI")

    # MACD direction
    macd_fast = _ema(closes, 12)
    macd_slow = _ema(closes, 26)

    if macd_fast is not None and macd_slow is not None:
        if macd_fast > macd_slow:
            vote("macd", "UP", "MACD bullish")
        elif macd_fast < macd_slow:
            vote("macd", "DOWN", "MACD bearish")

    # Momentum
    momentum = last - closes[-6]

    if momentum > 0:
        vote("momentum", "UP", "Positive momentum")
    elif momentum < 0:
        vote("momentum", "DOWN", "Negative momentum")

    # Latest candle
    candle = candles[-1]
    body = candle["close"] - candle["open"]
    candle_range = candle["high"] - candle["low"]

    if candle_range > 0:
        body_ratio = abs(body) / candle_range

        if body > 0 and body_ratio >= 0.65:
            vote("candle", "UP", "Strong bullish candle")
        elif body < 0 and body_ratio >= 0.65:
            vote("candle", "DOWN", "Strong bearish candle")

    # Mean
    mean = sum(closes[-20:]) / 20

    if last > mean:
        vote("mean", "UP", "Above recent average")
    elif last < mean:
        vote("mean", "DOWN", "Below recent average")

    # Breakout
    previous_high = max(highs[-21:-1])
    previous_low = min(lows[-21:-1])

    if last > previous_high:
        vote("breakout", "UP", "High breakout")
    elif last < previous_low:
        vote("breakout", "DOWN", "Low breakout")

    # Market structure
    higher_lows = all(
        lows[i] >= lows[i - 1]
        for i in range(-4, 0)
    )

    lower_highs = all(
        highs[i] <= highs[i - 1]
        for i in range(-4, 0)
    )

    if higher_lows:
        vote("structure", "UP", "Higher-low structure")
    elif lower_highs:
        vote("structure", "DOWN", "Lower-high structure")

    # Volatility filter
    ranges = [
        highs[i] - lows[i]
        for i in range(-14, 0)
    ]

    avg_range = sum(ranges) / len(ranges)

    if avg_range <= 0:
        return "WAIT", 0, "Market range too small", votes

    recent_range = sum(ranges[-5:]) / 5

    if recent_range < avg_range * 0.35:
        return "WAIT", 0, "Volatility too low", votes

    if recent_range > avg_range * 2.8:
        return "WAIT", 0, "Abnormally high volatility", votes

    total_weight = sum(weights.values())

    up_score = round(votes["UP"] / total_weight * 100)
    down_score = round(votes["DOWN"] / total_weight * 100)

    if up_score == down_score:
        return "WAIT", max(up_score, down_score), "No clear direction", votes

    if up_score > down_score:
        direction = "UP"
        score = up_score
        opposing = votes["DOWN"]
    else:
        direction = "DOWN"
        score = down_score
        opposing = votes["UP"]

    if score < MIN_SCORE:
        return "WAIT", score, "Quality filter: directional score below 80", votes

    if opposing >= 20:
        return "WAIT", score, "Conflicting indicator agreement", votes

    if len(reasons) < 6:
        return "WAIT", score, "Insufficient confirmations", votes

    return direction, score, "; ".join(reasons[:6]), votes


def analyze_pair(asset, feed, period=60):
    try:
        rows = feed.get_candles(
            asset,
            period=period,
            limit=180,
            completed_only=True
        )

        candles = _parse(rows)

        if len(candles) < MIN_CANDLES:
            return {
                "symbol": asset,
                "signal": "WAIT",
                "status": "WAIT",
                "confidence": 0,
                "reason": f"Need {MIN_CANDLES} candles; got {len(candles)}",
                "candles": len(candles),
                "period": period
            }

        signal, score, reason, votes = _analyze(candles)

        if signal == "WAIT":
            status = "WAIT"
        elif score >= STRONG_SCORE:
            status = "STRONG"
        else:
            status = "CONFIRMED"

        return {
            "symbol": asset,
            "signal": signal,
            "status": status,
            "confidence": score,
            "score": score,
            "reason": reason,
            "candles": len(candles),
            "period": period,
            "votes": votes
        }

    except Exception as exc:
        log.exception("Analysis failed for %s", asset)

        return {
            "symbol": asset,
            "signal": "WAIT",
            "status": "ERROR",
            "confidence": 0,
            "reason": str(exc),
            "candles": 0,
            "period": period
        }


def scan_all(
    assets,
    feed,
    period=60,
    top=100,
    engine="hybrid",
    include_neutral=True,
    **kwargs
):
    results = []

    for asset in list(assets)[:top]:
        result = analyze_pair(asset, feed, period)

        if include_neutral or result["signal"] != "WAIT":
            results.append(result)

    return {
        "results": results,
        "scanned": len(results),
        "up": sum(x["signal"] == "UP" for x in results),
        "down": sum(x["signal"] == "DOWN" for x in results),
        "waiting": sum(x["signal"] == "WAIT" for x in results)
    }