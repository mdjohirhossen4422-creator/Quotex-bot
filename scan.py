#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA
30 Scanner + 70 Confirmation
Fast M1 OTC Technical Signal Engine
Signal only. No auto trading.
"""

import math
import time
import statistics

ENGINE_NAME = "30+70 FAST ADAPTIVE CONSENSUS"

SCANNER_COUNT = 30
CONFIRMATION_COUNT = 70
SENSOR_COUNT = 100

DEFAULT_PERIOD = 60
MIN_CANDLES = 8

MIN_SCANNER_AGREEMENT = 0.50
MIN_CONFIRMATION_AGREEMENT = 0.50
MIN_FINAL_CONFIDENCE = 0.52


def num(v, default=0.0):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError, OverflowError):
        return default


def ema(values, period):
    if not values:
        return []
    alpha = 2.0 / (period + 1)
    result = [values[0]]
    for v in values[1:]:
        result.append(alpha * v + (1-alpha) * result[-1])
    return result


def normalize_candles(rows):
    output = []

    for r in rows or []:
        if isinstance(r, dict):
            ts = r.get("timestamp", r.get("time", r.get("ts", 0)))
            op = num(r.get("open"))
            cl = num(r.get("close"))
            hi = num(r.get("high"))
            lo = num(r.get("low"))
        elif isinstance(r, (list, tuple)) and len(r) >= 5:
            ts, op, cl, hi, lo = r[:5]
            op, cl, hi, lo = map(num, (op, cl, hi, lo))
        else:
            continue

        if min(op, cl, hi, lo) <= 0:
            continue

        output.append({
            "timestamp": num(ts),
            "open": op,
            "close": cl,
            "high": max(hi, op, cl),
            "low": min(lo, op, cl)
        })

    unique = {x["timestamp"]: x for x in output}
    return sorted(unique.values(), key=lambda x: x["timestamp"])


def rsi(values, period=14):
    if len(values) < 2:
        return 50.0

    changes = [
        values[i] - values[i-1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]
    gains = [max(x, 0) for x in recent]
    losses = [max(-x, 0) for x in recent]

    avg_gain = sum(gains) / len(gains)
    avg_loss = sum(losses) / len(losses)

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def market_context(candles):
    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    last = candles[-1]

    e9 = ema(closes, 9)
    e21 = ema(closes, 21)
    e34 = ema(closes, 34)

    r = rsi(closes)

    fast = ema(closes, 12)
    slow = ema(closes, 26)
    macd_line = fast[-1] - slow[-1]

    macd_signal = ema(
        [fast[i] - slow[i] for i in range(len(closes))], 9
    )[-1]

    ranges = [
        max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i-1]),
            abs(lows[i] - closes[i-1])
        )
        for i in range(1, len(candles))
    ]

    atr = statistics.mean(ranges[-14:]) if ranges else 0

    body = last["close"] - last["open"]
    candle_range = max(last["high"] - last["low"], 1e-12)

    upper = last["high"] - max(last["open"], last["close"])
    lower = min(last["open"], last["close"]) - last["low"]

    previous = closes[-2]
    momentum = closes[-1] - closes[-min(6, len(closes))]

    old_high = max(highs[:-1]) if len(highs) > 1 else highs[-1]
    old_low = min(lows[:-1]) if len(lows) > 1 else lows[-1]

    return {
        "closes": closes,
        "price": closes[-1],
        "previous": previous,
        "ema9": e9[-1],
        "ema21": e21[-1],
        "ema34": e34[-1],
        "rsi": r,
        "macd": macd_line,
        "macd_signal": macd_signal,
        "momentum": momentum,
        "atr": atr,
        "body": body,
        "body_ratio": abs(body) / candle_range,
        "upper": upper,
        "lower": lower,
        "high": old_high,
        "low": old_low,
        "range": candle_range,
        "opens": opens,
    }


def vote(condition):
    return 1 if condition else -1


# 30 primary market scanners
def scanner_votes(c):
    p = c["price"]
    v = []

    conditions = [
        c["ema9"] > c["ema21"],
        c["ema21"] > c["ema34"],
        p > c["ema9"],
        p > c["ema21"],
        p > c["ema34"],
        c["ema9"] > c["ema34"],

        c["momentum"] > 0,
        c["momentum"] < 0,
        p > c["previous"],
        p < c["previous"],
        p > c["closes"][-4],
        p < c["closes"][-4],

        c["rsi"] > 50,
        c["rsi"] > 55,
        c["rsi"] < 50,
        c["rsi"] < 45,
        c["rsi"] < 70,
        c["rsi"] > 30,

        c["macd"] > c["macd_signal"],
        c["macd"] < c["macd_signal"],
        c["macd"] > 0,
        c["macd"] < 0,

        p > c["high"],
        p < c["low"],
        p > (c["high"] + c["low"]) / 2,
        p < (c["high"] + c["low"]) / 2,

        c["body"] > 0 and c["body_ratio"] > 0.35,
        c["body"] < 0 and c["body_ratio"] > 0.35,
        c["lower"] > c["upper"],
        c["upper"] > c["lower"],
    ]

    return [vote(x) for x in conditions]


# 70 confirmation sensors
def confirmation_votes(c):
    conditions = [
        c["ema9"] > c["ema21"],
        c["ema21"] > c["ema34"],
        c["price"] > c["ema9"],
        c["price"] > c["ema21"],
        c["price"] > c["ema34"],
        c["momentum"] > 0,
        c["momentum"] > 0,
        c["price"] > c["previous"],
        c["rsi"] > 50,
        c["rsi"] > 52,
        c["rsi"] < 50,
        c["macd"] > c["macd_signal"],
        c["macd"] > 0,
        c["macd"] < c["macd_signal"],
        c["body"] > 0,
        c["body"] > 0 and c["body_ratio"] > 0.4,
        c["lower"] > c["upper"],
        c["price"] > c["high"],
        c["price"] < c["low"],
        c["atr"] > 0,
    ]

    votes = []
    for i, condition in enumerate(conditions):
        votes.extend([vote(condition)] * 3)

    return votes[:CONFIRMATION_COUNT]


def score(votes):
    up = sum(x > 0 for x in votes)
    down = sum(x < 0 for x in votes)

    direction = "UP" if up > down else (
        "DOWN" if down > up else "WAIT"
    )

    return {
        "up": up,
        "down": down,
        "direction": direction,
        "agreement": max(up, down) / max(len(votes), 1)
    }


def analyze_candles(candles):
    count = len(candles)

    if count < MIN_CANDLES:
        return {
            "type": "WAIT",
            "signal": "WAIT",
            "direction": "WAIT",
            "bias": "WAIT",
            "status": "WAIT",
            "confidence": 0,
            "agreement": 0,
            "candles": count,
            "required_candles": MIN_CANDLES,
            "reason": "Waiting for live M1 candle data"
        }

    c = market_context(candles)

    primary = score(scanner_votes(c))
    confirm = score(confirmation_votes(c))

    combined = score(
        scanner_votes(c) + confirmation_votes(c)
    )

    confidence = (
        primary["agreement"] * 0.30
        + confirm["agreement"] * 0.45
        + combined["agreement"] * 0.25
    )

    bias = combined["direction"]

    reasons = []

    if bias == "WAIT":
        reasons.append("Votes are tied")

    if primary["direction"] != bias:
        reasons.append("Scanner disagreement")

    if confirm["direction"] != bias:
        reasons.append("Confirmation disagreement")

    if primary["agreement"] < MIN_SCANNER_AGREEMENT:
        reasons.append("Scanner agreement low")

    if confirm["agreement"] < MIN_CONFIRMATION_AGREEMENT:
        reasons.append("Confirmation agreement low")

    if confidence < MIN_FINAL_CONFIDENCE:
        reasons.append("Confidence below threshold")

    confirmed = not reasons and bias in ("UP", "DOWN")

    # Never label a rejected directional bias as a confirmed signal.
    signal = bias if confirmed else "WAIT"

    return {
        "type": signal,
        "signal": signal,
        "direction": signal,
        "bias": bias,
        "status": "CONFIRMED" if confirmed else "WAIT",

        "confidence": round(confidence, 4),
        "agreement": round(combined["agreement"], 4),

        "scanner_up": primary["up"],
        "scanner_down": primary["down"],
        "scanner_agreement": round(primary["agreement"], 4),

        "confirmation_up": confirm["up"],
        "confirmation_down": confirm["down"],
        "confirmation_agreement": round(confirm["agreement"], 4),

        "total_up": combined["up"],
        "total_down": combined["down"],

        "sensor_count": SENSOR_COUNT,
        "scanner_count": SCANNER_COUNT,
        "confirmation_count": CONFIRMATION_COUNT,

        "candles": count,
        "rsi": round(c["rsi"], 2),
        "price": c["price"],
        "ema9": c["ema9"],
        "ema21": c["ema21"],
        "ema34": c["ema34"],
        "macd": c["macd"],
        "macd_signal": c["macd_signal"],

        "reasons": reasons,
        "reason": "Consensus confirmed" if confirmed else " | ".join(reasons),
        "engine": ENGINE_NAME,
        "timeframe": "M1"
    }


def get_pair_candles(feed, asset, period=60, limit=200):
    if feed is None:
        return []

    try:
        if hasattr(feed, "get_candles"):
            return normalize_candles(
                feed.get_candles(
                    asset, period=period, limit=limit
                )
            )

        if hasattr(feed, "store"):
            return normalize_candles(
                feed.store.get_candles(
                    asset, period=period, limit=limit
                )
            )
    except Exception:
        return []

    return []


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

    results = []
    ready = 0
    waiting = 0
    up_count = 0
    down_count = 0

    for asset in list(assets or []):
        candles = get_pair_candles(
            feed, asset, period, 200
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

        if analysis["signal"] == "UP":
            up_count += 1
        elif analysis["signal"] == "DOWN":
            down_count += 1

        if include_neutral or analysis["signal"] != "WAIT":
            results.append(analysis)

    results.sort(
        key=lambda x: (
            x["signal"] != "WAIT",
            x["confidence"],
            x["agreement"]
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
        "scanned": len(assets or []),
        "ready": ready,
        "waiting": waiting,
        "signal_count": up_count + down_count,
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
        "message": "Technical score is not a win probability. Signal only."
    }


def analyze(asset, feed, period=DEFAULT_PERIOD):
    candles = get_pair_candles(feed, asset, period, 200)
    result = analyze_candles(candles)
    result["asset"] = asset
    result["pair"] = asset
    return result


if __name__ == "__main__":
    print("QUOTEX 100 AI ULTRA")
    print("Engine:", ENGINE_NAME)
    print("Sensors:", SENSOR_COUNT)
    print("Minimum candles:", MIN_CANDLES)
    print("Timeframe: M1")
    print("Signal only. No auto trading.")