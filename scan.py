#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - 100 CHECK HYBRID SCANNER
M1 OTC signal scanner.

Analysis: 30 weighted checks
Confirmation: 70 weighted checks
Window: 8 completed candles
Minimum: 5 completed candles

Signal only. No auto trading.
"""

import time
import math
from statistics import mean


PERIOD = 60
WINDOW_CANDLES = 8
MIN_CANDLES = 5

MIN_CONFIDENCE = 58.0
MIN_MARGIN = 8.0


def _number(value, default=0.0):
    try:
        result = float(value)
        if math.isfinite(result):
            return result
    except (TypeError, ValueError):
        pass
    return default


def _parse_candle(row):
    """
    CandleStore tuple format:
    (timestamp, open, high, low, close, volume)

    Also supports dictionaries.
    """

    try:
        if isinstance(row, dict):
            ts = _number(
                row.get("ts", row.get("timestamp", row.get("time", 0)))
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

        if ts <= 0 or min(o, h, l, c) <= 0:
            return None

        if h < max(o, c) or l > min(o, c) or h < l:
            return None

        return {
            "ts": ts,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": v,
        }

    except Exception:
        return None


def _get_candles(pair, store):
    if store is None:
        return []

    try:
        rows = store.get_candles(
            pair,
            period=PERIOD,
            limit=WINDOW_CANDLES + 5,
            completed_only=True,
        )
    except TypeError:
        try:
            rows = store.get_candles(
                pair,
                period=PERIOD,
                limit=WINDOW_CANDLES + 5,
            )
        except Exception:
            return []
    except Exception:
        return []

    if not rows:
        return []

    now = time.time()
    candles = []

    for row in rows:
        candle = _parse_candle(row)
        if candle is None:
            continue

        # Never analyze a candle that has not finished.
        if candle["ts"] + PERIOD > now:
            continue

        candles.append(candle)

    candles.sort(key=lambda x: x["ts"])

    # Remove duplicate timestamps.
    unique = {}
    for candle in candles:
        unique[candle["ts"]] = candle

    candles = list(unique.values())
    candles.sort(key=lambda x: x["ts"])

    return candles[-WINDOW_CANDLES:]


def _ema(values, period):
    if not values:
        return 0.0

    period = max(1, min(int(period), len(values)))
    alpha = 2.0 / (period + 1.0)

    result = values[0]

    for value in values[1:]:
        result = alpha * value + (1.0 - alpha) * result

    return result


def _rsi(values):
    if len(values) < 2:
        return 50.0

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    avg_gain = mean(gains)
    avg_loss = mean(losses)

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _score(candles):
    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]

    up30 = 0.0
    down30 = 0.0

    up70 = 0.0
    down70 = 0.0

    # ---------------------------------
    # 30 POINTS: ANALYSIS CHECKS
    # ---------------------------------

    # 1. Overall candle direction
    for i in range(1, len(candles)):
        if closes[i] > opens[i]:
            up30 += 3.0
        elif closes[i] < opens[i]:
            down30 += 3.0

    # 2. Short-term movement
    if closes[-1] > closes[0]:
        up30 += 4.0
    elif closes[-1] < closes[0]:
        down30 += 4.0

    # 3. EMA direction
    fast = _ema(closes, min(3, len(closes)))
    slow = _ema(closes, min(5, len(closes)))

    if fast > slow:
        up30 += 4.0
    elif fast < slow:
        down30 += 4.0

    # 4. RSI momentum
    rsi = _rsi(closes)

    if 50 < rsi < 75:
        up30 += 3.0
    elif 25 < rsi < 50:
        down30 += 3.0

    # 5. Higher highs / lower lows
    if highs[-1] > highs[0]:
        up30 += 3.0

    if lows[-1] < lows[0]:
        down30 += 3.0

    # 6. Candle body strength
    last = candles[-1]
    body = abs(last["close"] - last["open"])
    candle_range = max(last["high"] - last["low"], 1e-12)
    body_ratio = body / candle_range

    if body_ratio >= 0.55:
        if last["close"] > last["open"]:
            up30 += 3.0
        elif last["close"] < last["open"]:
            down30 += 3.0

    # ---------------------------------
    # 70 POINTS: CONFIRMATION CHECKS
    # ---------------------------------

    # Trend confirmation
    if closes[-1] > fast and fast > slow:
        up70 += 15.0
    elif closes[-1] < fast and fast < slow:
        down70 += 15.0

    # Momentum confirmation
    if len(closes) >= 3:
        momentum = closes[-1] - closes[-3]

        if momentum > 0:
            up70 += 12.0
        elif momentum < 0:
            down70 += 12.0

    # Consecutive candle confirmation
    last_three = candles[-3:]

    green = sum(1 for x in last_three if x["close"] > x["open"])
    red = sum(1 for x in last_three if x["close"] < x["open"])

    if green >= 2:
        up70 += 12.0

    if red >= 2:
        down70 += 12.0

    # Breakout confirmation
    previous_high = max(highs[:-1])
    previous_low = min(lows[:-1])

    if closes[-1] > previous_high:
        up70 += 12.0

    if closes[-1] < previous_low:
        down70 += 12.0

    # RSI confirmation
    if 52 <= rsi <= 68:
        up70 += 8.0

    if 32 <= rsi <= 48:
        down70 += 8.0

    # Candle close position
    close_position = (
        (last["close"] - last["low"]) / candle_range
    )

    if close_position >= 0.70:
        up70 += 6.0

    if close_position <= 0.30:
        down70 += 6.0

    up_total = up30 + up70
    down_total = down30 + down70

    total = up_total + down_total

    if total <= 0:
        confidence = 50.0
    else:
        confidence = max(up_total, down_total) / total * 100.0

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
    }


def analyze_pair(pair, store):
    candles = _get_candles(pair, store)

    base = {
        "pair": pair,
        "timeframe": "M1",
        "period": PERIOD,
        "candle_count": len(candles),
        "window": WINDOW_CANDLES,
        "minimum_candles": MIN_CANDLES,
        "engine": "30 ANALYSIS + 70 CONFIRMATION",
        "status": "WAIT",
        "signal": "WAIT",
        "direction": "WAIT",
        "confidence": 0.0,
        "agreement": 0.0,
        "note": "",
        "timestamp": int(time.time()),
    }

    if len(candles) < MIN_CANDLES:
        base["note"] = (
            f"WAIT - {len(candles)}/{MIN_CANDLES} "
            "completed M1 candles"
        )
        return base

    result = _score(candles)

    up = result["up_score"]
    down = result["down_score"]
    confidence = result["confidence"]
    margin = result["margin"]

    base.update(result)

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

    if confidence < MIN_CONFIDENCE or margin < MIN_MARGIN:
        base["note"] = "WAIT - confirmation is weak"
        return base

    base["signal"] = direction
    base["direction"] = direction
    base["status"] = "PREVIEW"
    base["note"] = (
        f"{direction} preliminary M1 signal - "
        f"{len(candles)} completed candles"
    )

    return base


def scan(
    assets=None,
    feed=None,
    engine="hybrid",
    top=100,
    include_neutral=True,
    period=60,
    **kwargs,
):
    if feed is None:
        return []

    if assets is None:
        assets = []

        try:
            assets = list(getattr(feed, "assets", []) or [])
        except Exception:
            assets = []

        if not assets:
            try:
                assets = list(getattr(feed, "pairs", []) or [])
            except Exception:
                assets = []

    results = []

    for pair in list(assets)[:max(1, int(top))]:
        try:
            item = analyze_pair(pair, feed)

            if include_neutral or item["signal"] != "WAIT":
                results.append(item)

        except Exception as exc:
            results.append({
                "pair": pair,
                "timeframe": "M1",
                "status": "ERROR",
                "signal": "WAIT",
                "direction": "WAIT",
                "confidence": 0,
                "note": str(exc)[:180],
                "timestamp": int(time.time()),
            })

    results.sort(
        key=lambda x: (
            x.get("status") != "PREVIEW",
            -_number(x.get("confidence")),
        )
    )

    return results


def scan_all(
    assets=None,
    feed=None,
    engine="hybrid",
    top=100,
    include_neutral=True,
    period=60,
    **kwargs,
):
    return scan(
        assets=assets,
        feed=feed,
        engine=engine,
        top=top,
        include_neutral=include_neutral,
        period=period,
        **kwargs,
    )
