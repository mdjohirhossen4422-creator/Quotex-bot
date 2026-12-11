#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX 100 AI ULTRA PRO
100 adaptive rule-based sensors.
Stable signal lock, consensus and candle confirmation.
Signal-only. No auto trading.
"""

from __future__ import annotations

import time
import math
import threading
from collections import defaultdict


ENGINE_NAME = "100-SENSOR ADAPTIVE HYBRID"

PERIODS = {
    "M1": 60,
    "M5": 300,
    "M15": 900,
}

SENSOR_FAMILIES = [
    "trend",
    "momentum",
    "rsi",
    "macd",
    "breakout",
    "candle",
    "structure",
    "volatility",
    "mean_reversion",
    "tick_pressure",
]

MIN_CANDLES = 35
MIN_AGREEMENT = 65
MIN_CONFIDENCE = 65
LOCK_SECONDS = 60

_signal_lock = {}
_signal_history = defaultdict(list)
_lock = threading.RLock()


def clamp(value, low=-1.0, high=1.0):
    return max(low, min(high, value))


def average(values):
    return sum(values) / len(values) if values else 0.0


def ema(values, period):
    if not values:
        return 0.0

    period = max(1, int(period))
    alpha = 2.0 / (period + 1.0)

    result = float(values[0])

    for value in values[1:]:
        result = alpha * float(value) + (1-alpha) * result

    return result


def rsi(values, period=14):
    if len(values) < period + 1:
        return 50.0

    changes = [
        values[i] - values[i-1]
        for i in range(len(values)-period, len(values))
    ]

    gains = [max(0, x) for x in changes]
    losses = [max(0, -x) for x in changes]

    avg_gain = average(gains)
    avg_loss = average(losses)

    if avg_loss == 0:
        return 100.0 if avg_gain else 50.0

    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def normalize_candles(rows):
    result = []

    for row in rows or []:
        try:
            if len(row) < 5:
                continue

            ts, op, close, high, low = row[:5]

            candle = [
                int(float(ts)),
                float(op),
                float(close),
                float(high),
                float(low),
            ]

            if candle[0] <= 0:
                continue

            if min(candle[1:]) <= 0:
                continue

            if candle[3] < candle[4]:
                continue

            result.append(candle)

        except (TypeError, ValueError, OverflowError):
            continue

    result.sort(key=lambda x: x[0])

    unique = {}

    for candle in result:
        unique[candle[0]] = candle

    return list(unique.values())


def candle_direction(candle):
    op = candle[1]
    close = candle[2]

    if close > op:
        return 1

    if close < op:
        return -1

    return 0


def candle_strength(candle):
    op = candle[1]
    close = candle[2]
    high = candle[3]
    low = candle[4]

    span = max(high-low, abs(close-op), 1e-12)

    return clamp((close-op)/span)


def get_features(rows):

    closes = [x[2] for x in rows]
    opens = [x[1] for x in rows]
    highs = [x[3] for x in rows]
    lows = [x[4] for x in rows]

    last = rows[-1]

    return {
        "closes": closes,
        "opens": opens,
        "highs": highs,
        "lows": lows,
        "last": last,
        "rsi": rsi(closes, 14),
    }


def generate_sensors(rows):
    """
    Generates 100 deterministic analytical sensor votes.
    Each vote ranges from -1 (DOWN) to +1 (UP).
    """

    f = get_features(rows)

    closes = f["closes"]
    opens = f["opens"]
    highs = f["highs"]
    lows = f["lows"]

    last = f["last"]

    price = closes[-1]

    votes = []
    details = defaultdict(list)

    # 1. Trend family: 10 sensors.
    for period in range(5, 15):

        fast = ema(closes[-period*2:], max(2, period//2))
        slow = ema(closes[-period*3:], period)

        score = clamp(
            (fast-slow) / max(abs(price)*0.001, 1e-12) / 3
        )

        votes.append(score)
        details["trend"].append(score)

    # 2. Momentum family: 10 sensors.
    for period in range(2, 12):

        old = closes[-period-1]
        change = (price-old)/max(abs(old), 1e-12)

        score = clamp(change*500)

        votes.append(score)
        details["momentum"].append(score)

    # 3. RSI family: 10 sensors.
    for period in range(5, 15):

        value = rsi(closes, period)

        score = clamp((50-value)/30)

        votes.append(score)
        details["rsi"].append(score)

    # 4. MACD family: 10 sensors.
    for period in range(5, 15):

        fast = ema(closes[-period*3:], period)
        slow = ema(closes[-period*4:], period*2)

        score = clamp(
            (fast-slow)/max(abs(price)*0.001, 1e-12)/3
        )

        votes.append(score)
        details["macd"].append(score)

    # 5. Breakout family: 10 sensors.
    for period in range(5, 15):

        previous_high = max(highs[-period-1:-1])
        previous_low = min(lows[-period-1:-1])

        if price > previous_high:
            score = 1.0
        elif price < previous_low:
            score = -1.0
        else:
            midpoint = (previous_high+previous_low)/2
            score = clamp(
                (price-midpoint)/
                max(previous_high-previous_low, 1e-12)*2
            )

        votes.append(score)
        details["breakout"].append(score)

    # 6. Candle family: 10 sensors.
    for period in range(1, 11):

        subset = rows[-period:]

        strengths = [
            candle_strength(c)
            for c in subset
        ]

        score = average(strengths)

        votes.append(clamp(score))
        details["candle"].append(clamp(score))

    # 7. Structure family: 10 sensors.
    for period in range(5, 15):

        recent_high = max(highs[-period:])
        recent_low = min(lows[-period:])

        previous_high = max(highs[-period*2:-period])
        previous_low = min(lows[-period*2:-period])

        high_signal = (
            1 if recent_high > previous_high
            else -1 if recent_high < previous_high
            else 0
        )

        low_signal = (
            1 if recent_low > previous_low
            else -1 if recent_low < previous_low
            else 0
        )

        score = clamp((high_signal+low_signal)/2)

        votes.append(score)
        details["structure"].append(score)

    # 8. Volatility family: 10 sensors.
    for period in range(5, 15):

        subset = rows[-period:]

        ranges = [
            max(c[3]-c[4], 1e-12)
            for c in subset
        ]

        average_range = average(ranges)

        body = last[2]-last[1]

        score = clamp(
            body/max(average_range, 1e-12)*1.5
        )

        votes.append(score)
        details["volatility"].append(score)

    # 9. Mean reversion family: 10 sensors.
    for period in range(5, 15):

        mean_price = average(closes[-period:])

        distance = (
            price-mean_price
        ) / max(abs(mean_price)*0.001, 1e-12)

        score = clamp(-distance/3)

        votes.append(score)
        details["mean_reversion"].append(score)

    # 10. Tick-pressure proxy: 10 sensors.
    # Candle pressure proxy, not actual exchange order flow.
    for period in range(1, 11):

        subset = rows[-period:]

        pressure = average([
            candle_strength(c)
            for c in subset
        ])

        votes.append(clamp(pressure))
        details["tick_pressure"].append(clamp(pressure))

    return votes, details


def analyse_asset(asset, feed, period=60):

    try:
        rows = normalize_candles(
            feed.get_candles(asset, period, 250)
        )

        # Do not use the currently forming candle.
        current_bucket = int(time.time()//period)*period

        closed_rows = [
            row for row in rows
            if row[0] < current_bucket
        ]

        if len(closed_rows) < MIN_CANDLES:

            return {
                "asset": asset,
                "direction": "WAIT",
                "action": "WAIT",
                "confidence": 0,
                "agreement": 0,
                "sensor_count": 100,
                "used_sensors": len(closed_rows),
                "candles": len(closed_rows),
                "reason": "NOT ENOUGH CLOSED CANDLES",
                "period": period,
                "engine": ENGINE_NAME,
            }

        rows = closed_rows

        votes, details = generate_sensors(rows)

        up = sum(1 for x in votes if x > 0.10)
        down = sum(1 for x in votes if x < -0.10)
        neutral = 100-up-down

        total = max(len(votes), 1)

        up_percent = up/total*100
        down_percent = down/total*100

        net_score = average(votes)

        if up_percent > down_percent:
            direction = "UP"
            agreement = up_percent
        elif down_percent > up_percent:
            direction = "DOWN"
            agreement = down_percent
        else:
            direction = "WAIT"
            agreement = max(up_percent, down_percent)

        confidence = min(
            99,
            round(
                (agreement*0.65)
                + (abs(net_score)*35)
            )
        )

        # Candle confirmation.
        last = rows[-1]
        previous = rows[-2]

        current_body = candle_strength(last)
        previous_direction = candle_direction(previous)

        confirmed = (
            direction == "UP" and current_body > 0.05
            or direction == "DOWN" and current_body < -0.05
        )

        # Reject weak or conflicting signals.
        if (
            direction == "WAIT"
            or agreement < MIN_AGREEMENT
            or confidence < MIN_CONFIDENCE
            or not confirmed
        ):
            direction = "WAIT"

        if direction == "WAIT":
            action = "WAIT"
        elif direction == "UP":
            action = "CALL"
        else:
            action = "PUT"

        candle_ts = rows[-1][0]

        return {
            "asset": asset,
            "symbol": asset,
            "direction": direction,
            "signal": direction,
            "action": action,
            "confidence": confidence,
            "agreement": round(agreement, 1),
            "engine_agreement": f"{up}/{down}",
            "up_votes": up,
            "down_votes": down,
            "neutral_votes": neutral,
            "sensor_count": 100,
            "families": SENSOR_FAMILIES,
            "engine": ENGINE_NAME,
            "period": period,
            "timeframe": {
                60: "M1",
                300: "M5",
                900: "M15",
            }.get(period, str(period)),
            "candle_ts": candle_ts,
            "candle_confirmed": confirmed,
            "previous_direction": previous_direction,
            "reason": (
                "STRONG CONSENSUS"
                if direction != "WAIT"
                else "WEAK OR CONFLICTING SIGNAL"
            ),
            "timestamp": int(time.time()),
        }

    except Exception as exc:

        return {
            "asset": asset,
            "direction": "WAIT",
            "action": "WAIT",
            "confidence": 0,
            "agreement": 0,
            "sensor_count": 100,
            "engine": ENGINE_NAME,
            "reason": str(exc),
            "timestamp": int(time.time()),
        }


def apply_signal_lock(result, period=60):

    asset = result.get("asset", "")
    candle_ts = result.get("candle_ts", 0)

    if not asset or not candle_ts:
        return result

    key = (asset, int(period))

    with _lock:

        previous = _signal_lock.get(key)

        # Keep the first confirmed decision throughout the same candle.
        if previous and previous["candle_ts"] == candle_ts:

            locked = dict(previous["result"])
            locked["locked"] = True
            locked["lock_message"] = "SIGNAL LOCK ACTIVE"

            return locked

        if result.get("direction") in ("UP", "DOWN"):

            saved = dict(result)
            saved["locked"] = True

            _signal_lock[key] = {
                "candle_ts": candle_ts,
                "result": saved,
                "created_at": time.time(),
            }

            history = _signal_history[key]
            history.append(saved)

            if len(history) > 100:
                del history[:-100]

            result = dict(saved)
            result["lock_message"] = "NEW SIGNAL LOCKED"

        else:
            result = dict(result)
            result["locked"] = False

        return result


def scan_one(asset, feed, period=60):

    result = analyse_asset(asset, feed, period)

    if result.get("direction") in ("UP", "DOWN"):
        result = apply_signal_lock(result, period)

    return result


def scan_all(
    assets=None,
    feed=None,
    engine="hybrid",
    top=200,
    include_neutral=True,
    period=60,
    **kwargs
):
    """
    Compatible with:
        scan_all(assets, feed)
        scan_all(assets=assets, feed=feed)
    """

    if feed is None and hasattr(assets, "get_candles"):
        feed = assets
        assets = None

    if feed is None:
        return []

    if assets is None:
        assets = getattr(feed, "assets", None)

    if not assets:
        return []

    results = []

    for asset in list(assets)[:max(1, int(top))]:

        result = scan_one(
            str(asset),
            feed,
            int(period)
        )

        if include_neutral or result.get("direction") != "WAIT":
            results.append(result)

    results.sort(
        key=lambda x: (
            x.get("direction") != "WAIT",
            x.get("confidence", 0),
            x.get("agreement", 0)
        ),
        reverse=True
    )

    return results


def get_signal_history(asset=None, period=60):

    with _lock:

        if asset is not None:
            return list(
                _signal_history.get((asset, int(period)), [])
            )

        output = []

        for key, values in _signal_history.items():
            if key[1] == int(period):
                output.extend(values)

        return output


def reset_signal_lock():

    with _lock:
        _signal_lock.clear()
        _signal_history.clear()


__all__ = [
    "scan_all",
    "scan_one",
    "analyse_asset",
    "generate_sensors",
    "apply_signal_lock",
    "get_signal_history",
    "reset_signal_lock",
    "ENGINE_NAME",
    "SENSOR_FAMILIES",
]