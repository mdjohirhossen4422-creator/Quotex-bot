#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - ULTRA 8 CANDLE SIGNAL ENGINE
30 Analysis Points + 70 Confirmation Points
M1 OTC | Next Candle Prediction

Signal only. No auto trading.
"""

import time
import math
from statistics import mean


PERIOD = 60
WINDOW_CANDLES = 8
MIN_CANDLES = 8

MIN_CONFIDENCE = 58.0
MIN_MARGIN = 8.0

CONFIRMED_CONFIDENCE = 68.0
CONFIRMED_MARGIN = 24.0


def _number(value, default=0.0):
    try:
        value = float(value)
        if math.isfinite(value):
            return value
    except (TypeError, ValueError):
        pass
    return default


def _parse_candle(row):
    try:
        if isinstance(row, dict):
            ts = _number(
                row.get("ts",
                row.get("timestamp",
                row.get("time", 0)))
            )

            o = _number(row.get("open", row.get("o", 0)))
            h = _number(row.get("high", row.get("h", 0)))
            l = _number(row.get("low", row.get("l", 0)))
            c = _number(row.get("close", row.get("c", 0)))
            v = _number(row.get("volume", row.get("v", 0)))

        elif isinstance(row, (list, tuple)) and len(row) >= 6:
            ts, o, h, l, c, v = row[:6]

            ts = _number(ts)
            o = _number(o)
            h = _number(h)
            l = _number(l)
            c = _number(c)
            v = _number(v)

        elif isinstance(row, (list, tuple)) and len(row) >= 5:
            ts, o, h, l, c = row[:5]

            ts = _number(ts)
            o = _number(o)
            h = _number(h)
            l = _number(l)
            c = _number(c)
            v = 0.0

        else:
            return None

        # Normalize millisecond timestamps.
        if ts > 100000000000:
            ts /= 1000.0

        if ts <= 0 or min(o, h, l, c) <= 0:
            return None

        if h < max(o, c) or l > min(o, c):
            return None

        if h < l:
            return None

        return {
            "ts": ts,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": v
        }

    except Exception:
        return None


def _get_candles(pair, store, period=PERIOD):
    if store is None:
        return []

    try:
        rows = store.get_candles(
            pair,
            period=period,
            limit=WINDOW_CANDLES + 5,
            completed_only=True
        )

    except TypeError:
        try:
            rows = store.get_candles(
                pair,
                period=period,
                limit=WINDOW_CANDLES + 5
            )
        except Exception:
            return []

    except Exception:
        return []

    if not rows:
        return []

    now = time.time()
    unique = {}

    for row in rows:
        candle = _parse_candle(row)

        if candle is None:
            continue

        # Only completed candles.
        if candle["ts"] + period > now:
            continue

        unique[candle["ts"]] = candle

    candles = sorted(
        unique.values(),
        key=lambda x: x["ts"]
    )

    return candles[-WINDOW_CANDLES:]


def _ema(values, period):
    if not values:
        return 0.0

    alpha = 2.0 / (period + 1.0)
    result = values[0]

    for value in values[1:]:
        result = (
            alpha * value +
            (1.0 - alpha) * result
        )

    return result


def _rsi(values, period=7):
    if len(values) < 2:
        return 50.0

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    changes = changes[-period:]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = mean(gains)
    avg_loss = mean(losses)

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss

    return 100.0 - (100.0 / (1.0 + rs))


def _add(score, direction, points):
    if direction == "UP":
        score["up"] += points
    elif direction == "DOWN":
        score["down"] += points


def _score(candles):

    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    last = candles[-1]

    score30 = {"up": 0.0, "down": 0.0}
    score70 = {"up": 0.0, "down": 0.0}

    # ---------------------------------
    # 30 POINTS: MARKET ANALYSIS
    # ---------------------------------

    # 1. Eight candle direction: 8 points.
    green = sum(
        1 for x in candles
        if x["close"] > x["open"]
    )

    red = sum(
        1 for x in candles
        if x["close"] < x["open"]
    )

    if green > red:
        _add(score30, "UP", 8)
    elif red > green:
        _add(score30, "DOWN", 8)

    # 2. Net price movement: 6 points.
    movement = closes[-1] - closes[0]

    if movement > 0:
        _add(score30, "UP", 6)
    elif movement < 0:
        _add(score30, "DOWN", 6)

    # 3. EMA trend: 6 points.
    fast = _ema(closes, 3)
    slow = _ema(closes, 5)

    if fast > slow:
        _add(score30, "UP", 6)
    elif fast < slow:
        _add(score30, "DOWN", 6)

    # 4. RSI analysis: 4 points.
    rsi = _rsi(closes)

    if 50 < rsi < 70:
        _add(score30, "UP", 4)
    elif 30 < rsi < 50:
        _add(score30, "DOWN", 4)

    # 5. Candle body strength: 3 points.
    candle_range = max(
        last["high"] - last["low"],
        1e-12
    )

    body = abs(last["close"] - last["open"])
    body_ratio = body / candle_range

    if body_ratio >= 0.55:
        if last["close"] > last["open"]:
            _add(score30, "UP", 3)
        elif last["close"] < last["open"]:
            _add(score30, "DOWN", 3)

    # 6. Candle closing position: 3 points.
    close_position = (
        last["close"] - last["low"]
    ) / candle_range

    if close_position >= 0.75:
        _add(score30, "UP", 3)
    elif close_position <= 0.25:
        _add(score30, "DOWN", 3)

    # ---------------------------------
    # 70 POINTS: ULTRA CONFIRMATION
    # ---------------------------------

    # 1. Trend confirmation: 18 points.
    if fast > slow:
        _add(score70, "UP", 10)
    elif fast < slow:
        _add(score70, "DOWN", 10)

    if closes[-1] > fast:
        _add(score70, "UP", 8)
    elif closes[-1] < fast:
        _add(score70, "DOWN", 8)

    # 2. Momentum confirmation: 14 points.
    momentum = closes[-1] - closes[-3]

    if momentum > 0:
        _add(score70, "UP", 8)
    elif momentum < 0:
        _add(score70, "DOWN", 8)

    recent_slope = (
        closes[-1] - closes[-4]
    )

    if recent_slope > 0:
        _add(score70, "UP", 6)
    elif recent_slope < 0:
        _add(score70, "DOWN", 6)

    # 3. Last three candle confirmation: 10 points.
    last_three = candles[-3:]

    green3 = sum(
        1 for x in last_three
        if x["close"] > x["open"]
    )

    red3 = sum(
        1 for x in last_three
        if x["close"] < x["open"]
    )

    if green3 >= 2:
        _add(score70, "UP", 10)
    elif red3 >= 2:
        _add(score70, "DOWN", 10)

    # 4. Breakout confirmation: 10 points.
    previous_high = max(highs[:-1])
    previous_low = min(lows[:-1])

    if last["close"] > previous_high:
        _add(score70, "UP", 10)

    elif last["close"] < previous_low:
        _add(score70, "DOWN", 10)

    # 5. RSI confirmation: 8 points.
    if 52 <= rsi <= 68:
        _add(score70, "UP", 8)

    elif 32 <= rsi <= 48:
        _add(score70, "DOWN", 8)

    # 6. Wick rejection: 5 points.
    upper_wick = (
        last["high"] -
        max(last["open"], last["close"])
    )

    lower_wick = (
        min(last["open"], last["close"]) -
        last["low"]
    )

    if lower_wick > upper_wick * 1.5:
        _add(score70, "UP", 5)

    elif upper_wick > lower_wick * 1.5:
        _add(score70, "DOWN", 5)

    # 7. Volatility confirmation: 5 points.
    ranges = [
        x["high"] - x["low"]
        for x in candles[:-1]
    ]

    avg_range = mean(ranges) if ranges else 0
    current_range = last["high"] - last["low"]

    # Avoid extremely weak or unusually large candles.
    if avg_range > 0:
        volatility_ratio = current_range / avg_range

        if 0.5 <= volatility_ratio <= 1.8:
            if last["close"] > last["open"]:
                _add(score70, "UP", 5)
            elif last["close"] < last["open"]:
                _add(score70, "DOWN", 5)

    up30 = score30["up"]
    down30 = score30["down"]

    up70 = score70["up"]
    down70 = score70["down"]

    up_total = up30 + up70
    down_total = down30 + down70

    total = up_total + down_total

    if total > 0:
        confidence = (
            max(up_total, down_total) /
            total * 100
        )
    else:
        confidence = 50.0

    margin = abs(up_total - down_total)

    return {
        "up30": round(up30, 2),
        "down30": round(down30, 2),

        "up70": round(up70, 2),
        "down70": round(down70, 2),

        "up_score": round(up_total, 2),
        "down_score": round(down_total, 2),

        "confidence": round(confidence, 2),
        "margin": round(margin, 2),

        "rsi": round(rsi, 2),
        "ema_fast": round(fast, 8),
        "ema_slow": round(slow, 8),

        "green_candles": green,
        "red_candles": red,

        "momentum": round(momentum, 8),
        "body_ratio": round(body_ratio, 3),
        "close_position": round(close_position, 3),
    }


def analyze_pair(pair, store, period=PERIOD):

    period = max(1, int(period))

    candles = _get_candles(
        pair,
        store,
        period
    )

    base = {
        "pair": pair,
        "timeframe": "M1",
        "period": period,

        "candle_count": len(candles),
        "window": WINDOW_CANDLES,
        "minimum_candles": MIN_CANDLES,

        "engine": "QX ULTRA 8 CANDLE 30+70",

        "status": "WAIT",
        "signal": "WAIT",
        "direction": "WAIT",

        "confidence": 0.0,
        "agreement": 0.0,

        "note": "",
        "timestamp": int(time.time())
    }

    if len(candles) < MIN_CANDLES:
        base["note"] = (
            f"WAIT - {len(candles)}/8 "
            "completed candles required"
        )
        return base

    result = _score(candles)

    base.update(result)

    up = result["up_score"]
    down = result["down_score"]

    confidence = result["confidence"]
    margin = result["margin"]

    if up > down:
        direction = "UP"

    elif down > up:
        direction = "DOWN"

    else:
        direction = "WAIT"

    base["agreement"] = round(
        max(up, down), 2
    )

    if direction == "WAIT":
        base["note"] = "WAIT - no clear direction"
        return base

    if (
        confidence < MIN_CONFIDENCE
        or margin < MIN_MARGIN
    ):
        base["note"] = (
            "WAIT - weak market confirmation"
        )
        return base

    base["signal"] = direction
    base["direction"] = direction

    # Stronger confirmation.
    if (
        confidence >= CONFIRMED_CONFIDENCE
        and margin >= CONFIRMED_MARGIN
    ):
        base["status"] = "CONFIRMED"
        base["note"] = (
            f"{direction} CONFIRMED - "
            "8 candle market agreement"
        )

    else:
        base["status"] = "PREVIEW"
        base["note"] = (
            f"{direction} PREVIEW - "
            "market confirmation is moderate"
        )

    return base


def scan(
    assets=None,
    feed=None,
    engine="hybrid",
    top=100,
    include_neutral=True,
    period=PERIOD,
    **kwargs
):

    if feed is None:
        return []

    period = max(1, int(period))

    if assets is None:
        assets = []

        try:
            assets = list(
                getattr(feed, "assets", []) or []
            )
        except Exception:
            pass

        if not assets:
            try:
                assets = list(
                    getattr(feed, "pairs", []) or []
                )
            except Exception:
                pass

    results = []

    for pair in list(assets)[:max(1, int(top))]:

        try:
            item = analyze_pair(
                pair,
                feed,
                period=period
            )

            if include_neutral or item["signal"] != "WAIT":
                results.append(item)

        except Exception as exc:

            results.append({
                "pair": pair,
                "timeframe": "M1",
                "period": period,

                "status": "ERROR",
                "signal": "WAIT",
                "direction": "WAIT",

                "confidence": 0,
                "agreement": 0,

                "note": str(exc)[:180],
                "timestamp": int(time.time())
            })

    results.sort(
        key=lambda x: (
            x.get("status") == "ERROR",
            x.get("status") == "WAIT",
            -_number(x.get("confidence"))
        )
    )

    return results


def scan_all(
    assets=None,
    feed=None,
    engine="hybrid",
    top=100,
    include_neutral=True,
    period=PERIOD,
    **kwargs
):

    return scan(
        assets=assets,
        feed=feed,
        engine=engine,
        top=top,
        include_neutral=include_neutral,
        period=period,
        **kwargs
    )
