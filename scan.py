import os
import math
import logging
from typing import Any

log = logging.getLogger("QXScanner")

MIN_CANDLES = int(os.getenv("MIN_CANDLES", "35"))
MIN_SCORE = float(os.getenv("MIN_SCORE", "80"))
STRONG_SCORE = float(os.getenv("STRONG_SCORE", "90"))
MAX_CANDLES = 180


def _get(row, key, index, default=None):
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row[index]
    except (IndexError, TypeError):
        return default


def _parse(rows):
    result = []

    for row in rows or []:
        try:
            if isinstance(row, dict):
                ts = row.get("timestamp", row.get("time", row.get("ts")))
                o = row.get("open", row.get("o"))
                h = row.get("high", row.get("h"))
                l = row.get("low", row.get("l"))
                c = row.get("close", row.get("c"))
            else:
                # CandleStore tuple: timestamp, open, close, high, low
                ts = _get(row, "timestamp", 0)
                o = _get(row, "open", 1)
                c = _get(row, "close", 2)
                h = _get(row, "high", 3)
                l = _get(row, "low", 4)

            o, h, l, c = map(float, (o, h, l, c))

            if not all(math.isfinite(x) for x in (o, h, l, c)):
                continue
            if min(o, h, l, c) <= 0 or h < l:
                continue

            result.append({
                "timestamp": ts,
                "open": o,
                "high": h,
                "low": l,
                "close": c
            })
        except (TypeError, ValueError, OverflowError):
            continue

    # Remove duplicate timestamps and sort oldest to newest
    unique = {}
    for candle in result:
        unique[candle["timestamp"]] = candle

    result = list(unique.values())
    result.sort(key=lambda x: str(x["timestamp"]))
    return result[-MAX_CANDLES:]


def _ema(values, period):
    if len(values) < period:
        return None

    alpha = 2 / (period + 1)
    value = sum(values[:period]) / period

    for price in values[period:]:
        value = price * alpha + value * (1 - alpha)

    return value


def _rsi(values, period=7):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes[-period:]]
    losses = [max(-x, 0) for x in changes[-period:]]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100 if avg_gain > 0 else 50

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def _analyze(candles):
    if len(candles) < MIN_CANDLES:
        return None

    closes = [x["close"] for x in candles]
    last = candles[-1]
    previous = candles[-2]

    ema_fast = _ema(closes, 5)
    ema_slow = _ema(closes, 13)
    rsi = _rsi(closes)

    if ema_fast is None or ema_slow is None or rsi is None:
        return None

    votes = {"UP": 0.0, "DOWN": 0.0}
    reasons = []

    def vote(direction, weight, reason):
        votes[direction] += weight
        reasons.append(reason)

    # EMA trend
    if ema_fast > ema_slow:
        vote("UP", 15, "EMA bullish")
    elif ema_fast < ema_slow:
        vote("DOWN", 15, "EMA bearish")

    # Recent trend
    if closes[-1] > closes[-4]:
        vote("UP", 10, "Short trend bullish")
    elif closes[-1] < closes[-4]:
        vote("DOWN", 10, "Short trend bearish")

    # RSI
    if 52 <= rsi <= 72:
        vote("UP", 10, "RSI bullish")
    elif 28 <= rsi <= 48:
        vote("DOWN", 10, "RSI bearish")

    # Momentum
    momentum = closes[-1] - closes[-4]
    if momentum > 0:
        vote("UP", 10, "Positive momentum")
    elif momentum < 0:
        vote("DOWN", 10, "Negative momentum")

    # Latest candle body
    if last["close"] > last["open"]:
        vote("UP", 10, "Bullish candle")
    elif last["close"] < last["open"]:
        vote("DOWN", 10, "Bearish candle")

    # MACD-style EMA comparison
    ema_short = _ema(closes, 8)
    ema_long = _ema(closes, 21)

    if ema_short is not None and ema_long is not None:
        if ema_short > ema_long:
            vote("UP", 10, "MACD trend bullish")
        elif ema_short < ema_long:
            vote("DOWN", 10, "MACD trend bearish")

    # Recent high/low breakout
    recent = candles[-11:-1]
    if len(recent) >= 5:
        recent_high = max(x["high"] for x in recent)
        recent_low = min(x["low"] for x in recent)

        if last["close"] > recent_high:
            vote("UP", 10, "High breakout")
        elif last["close"] < recent_low:
            vote("DOWN", 10, "Low breakout")

    # Candle structure
    if last["high"] > previous["high"] and last["low"] > previous["low"]:
        vote("UP", 10, "Higher high and higher low")
    elif last["high"] < previous["high"] and last["low"] < previous["low"]:
        vote("DOWN", 10, "Lower high and lower low")

    up = votes["UP"]
    down = votes["DOWN"]
    total = up + down

    if total <= 0:
        return {
            "signal": "WAIT",
            "confidence": 0,
            "reason": "No clear directional agreement",
            "candles": len(candles)
        }

    direction = "UP" if up > down else "DOWN"
    score = max(up, down) / total * 100
    opposition = min(up, down)

    if score < MIN_SCORE or opposition >= 25:
        return {
            "signal": "WAIT",
            "confidence": round(score, 1),
            "reason": "Insufficient indicator agreement",
            "candles": len(candles)
        }

    return {
        "signal": direction,
        "confidence": round(score, 1),
        "strength": "STRONG" if score >= STRONG_SCORE else "NORMAL",
        "reason": ", ".join(reasons),
        "candles": len(candles),
        "rsi": round(rsi, 2),
        "ema_fast": ema_fast,
        "ema_slow": ema_slow,
        "candle_timestamp": last["timestamp"]
    }


def analyze_pair(asset, feed, period=60):
    try:
        rows = feed.get_candles(
            asset,
            period=period,
            limit=MAX_CANDLES,
            completed_only=True
        )

        candles = _parse(rows)

        if len(candles) < MIN_CANDLES:
            return {
                "asset": asset,
                "signal": "WAIT",
                "confidence": 0,
                "reason": f"Need {MIN_CANDLES} completed candles; got {len(candles)}",
                "candles": len(candles)
            }

        result = _analyze(candles)
        result["asset"] = asset
        return result

    except Exception as exc:
        log.exception("Analysis failed for %s: %s", asset, exc)
        return {
            "asset": asset,
            "signal": "WAIT",
            "confidence": 0,
            "reason": "Analysis error",
            "candles": 0
        }


def scan_all(assets, feed, period=60, top=None,
             engine="hybrid", include_neutral=True):
    results = []

    for asset in assets:
        result = analyze_pair(asset, feed, period)
        results.append(result)

    return {
        "results": results,
        "scanned": len(results),
        "up": sum(1 for x in results if x["signal"] == "UP"),
        "down": sum(1 for x in results if x["signal"] == "DOWN"),
        "waiting": sum(1 for x in results if x["signal"] == "WAIT")
    }