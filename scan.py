#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT SMART SIGNAL ENGINE
30 analysis points + 70 confirmation points.
M1, 8 completed candles. Signal only; no auto trading.

IMPORTANT:
- This module analyzes only candles supplied by CandleStore.
- It does not create live data or connect to Quotex/OTC by itself.
- Confidence is a score, not a probability or win-rate guarantee.
"""

import math
import time
from statistics import mean

PERIOD = 60
WINDOW_CANDLES = 8
MIN_CANDLES = 8

# Conservative filters. Tune only after forward-testing.
MIN_CONFIDENCE = 62.0
MIN_MARGIN = 14.0
CONFIRMED_CONFIDENCE = 72.0
CONFIRMED_MARGIN = 28.0


def _num(value, default=0.0):
    try:
        value = float(value)
        return value if math.isfinite(value) else default
    except (TypeError, ValueError):
        return default


def _parse(row):
    try:
        if isinstance(row, dict):
            ts = _num(row.get("ts", row.get("timestamp", row.get("time", 0))))
            o = _num(row.get("open", row.get("o", 0)))
            h = _num(row.get("high", row.get("h", 0)))
            l = _num(row.get("low", row.get("l", 0)))
            c = _num(row.get("close", row.get("c", 0)))
            v = _num(row.get("volume", row.get("v", 0)))
        elif isinstance(row, (list, tuple)) and len(row) >= 5:
            ts, o, h, l, c = map(_num, row[:5])
            v = _num(row[5]) if len(row) > 5 else 0.0
        else:
            return None

        if ts > 100_000_000_000:
            ts /= 1000.0
        if ts <= 0 or min(o, h, l, c) <= 0:
            return None
        if h < max(o, c) or l > min(o, c) or h < l:
            return None
        return {"ts": ts, "open": o, "high": h, "low": l,
                "close": c, "volume": v}
    except Exception:
        return None


def _get_candles(pair, store, period):
    if store is None:
        return []
    try:
        rows = store.get_candles(
            pair, period=period, limit=WINDOW_CANDLES + 12,
            completed_only=True
        )
    except TypeError:
        try:
            rows = store.get_candles(pair, period, WINDOW_CANDLES + 12, True)
        except Exception:
            return []
    except Exception:
        return []

    now = time.time()
    unique = {}
    for row in rows or []:
        candle = _parse(row)
        if candle and candle["ts"] + period <= now + 0.5:
            unique[int(candle["ts"])] = candle

    ordered = sorted(unique.values(), key=lambda x: x["ts"])
    # Reject gaps: the eight bars must be consecutive M1 candles.
    if len(ordered) >= WINDOW_CANDLES:
        ordered = ordered[-WINDOW_CANDLES:]
        for a, b in zip(ordered, ordered[1:]):
            if abs((b["ts"] - a["ts"]) - period) > 2:
                return []
    return ordered


def _ema(values, length):
    alpha = 2.0 / (length + 1.0)
    result = values[0]
    for value in values[1:]:
        result = alpha * value + (1.0 - alpha) * result
    return result


def _rsi(values, length=7):
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    changes = changes[-length:]
    gains = [max(x, 0.0) for x in changes]
    losses = [max(-x, 0.0) for x in changes]
    avg_gain = mean(gains) if gains else 0.0
    avg_loss = mean(losses) if losses else 0.0
    if avg_loss <= 1e-15:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + rs)


def _vote(scores, direction, points):
    if direction in ("UP", "DOWN"):
        scores[direction] += points


def _analyze(candles):
    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]
    last = candles[-1]

    a, b = {"UP": 0.0, "DOWN": 0.0}, {"UP": 0.0, "DOWN": 0.0}
    fast, slow = _ema(closes, 3), _ema(closes, 5)
    rsi = _rsi(closes)
    rng = max(last["high"] - last["low"], 1e-12)
    body_ratio = abs(last["close"] - last["open"]) / rng
    close_pos = (last["close"] - last["low"]) / rng

    # 30 analysis points
    green = sum(c > o for o, c in zip(opens, closes))
    red = sum(c < o for o, c in zip(opens, closes))
    _vote(a, "UP" if green > red else "DOWN" if red > green else None, 8)

    net = closes[-1] - closes[0]
    _vote(a, "UP" if net > 0 else "DOWN" if net < 0 else None, 6)
    _vote(a, "UP" if fast > slow else "DOWN" if fast < slow else None, 6)

    if 50 < rsi < 70:
        _vote(a, "UP", 4)
    elif 30 < rsi < 50:
        _vote(a, "DOWN", 4)

    if body_ratio >= 0.55:
        _vote(a, "UP" if last["close"] > last["open"] else
              "DOWN" if last["close"] < last["open"] else None, 3)
    if close_pos >= 0.75:
        _vote(a, "UP", 3)
    elif close_pos <= 0.25:
        _vote(a, "DOWN", 3)

    # 70 confirmation points
    _vote(b, "UP" if fast > slow else "DOWN" if fast < slow else None, 10)
    _vote(b, "UP" if closes[-1] > fast else
          "DOWN" if closes[-1] < fast else None, 8)

    momentum = closes[-1] - closes[-3]
    _vote(b, "UP" if momentum > 0 else "DOWN" if momentum < 0 else None, 8)
    slope = closes[-1] - closes[-4]
    _vote(b, "UP" if slope > 0 else "DOWN" if slope < 0 else None, 6)

    last3 = candles[-3:]
    g3 = sum(x["close"] > x["open"] for x in last3)
    r3 = sum(x["close"] < x["open"] for x in last3)
    _vote(b, "UP" if g3 >= 2 else "DOWN" if r3 >= 2 else None, 10)

    prev_high, prev_low = max(highs[:-1]), min(lows[:-1])
    _vote(b, "UP" if last["close"] > prev_high else
          "DOWN" if last["close"] < prev_low else None, 10)

    if 52 <= rsi <= 68:
        _vote(b, "UP", 8)
    elif 32 <= rsi <= 48:
        _vote(b, "DOWN", 8)

    upper = last["high"] - max(last["open"], last["close"])
    lower = min(last["open"], last["close"]) - last["low"]
    if lower > upper * 1.5:
        _vote(b, "UP", 5)
    elif upper > lower * 1.5:
        _vote(b, "DOWN", 5)

    avg_range = mean([x["high"] - x["low"] for x in candles[:-1]])
    vol_ratio = rng / avg_range if avg_range > 1e-15 else 0
    if 0.5 <= vol_ratio <= 1.8:
        _vote(b, "UP" if last["close"] > last["open"] else
              "DOWN" if last["close"] < last["open"] else None, 5)

    up, down = a["UP"] + b["UP"], a["DOWN"] + b["DOWN"]
    total = up + down
    confidence = 100.0 * max(up, down) / total if total else 50.0
    margin = abs(up - down)
    direction = "UP" if up > down else "DOWN" if down > up else "WAIT"

    return {
        "up30": round(a["UP"], 1), "down30": round(a["DOWN"], 1),
        "up70": round(b["UP"], 1), "down70": round(b["DOWN"], 1),
        "up_score": round(up, 1), "down_score": round(down, 1),
        "confidence": round(confidence, 1), "margin": round(margin, 1),
        "rsi": round(rsi, 1), "ema_fast": fast, "ema_slow": slow,
        "green_candles": green, "red_candles": red,
        "momentum": momentum, "body_ratio": round(body_ratio, 3),
        "close_position": round(close_pos, 3),
        "direction": direction,
    }


def analyze_pair(pair, store, period=PERIOD):
    period = max(1, int(period))
    candles = _get_candles(pair, store, period)
    base = {
        "pair": pair, "timeframe": "M1", "period": period,
        "candle_count": len(candles), "window": WINDOW_CANDLES,
        "minimum_candles": MIN_CANDLES,
        "engine": "QX SMART 30+70",
        "status": "WAIT", "signal": "WAIT", "direction": "WAIT",
        "confidence": 0.0, "agreement": 0.0,
        "note": "", "timestamp": int(time.time())
    }
    if len(candles) < MIN_CANDLES:
        base["note"] = f"WAIT - {len(candles)}/8 consecutive completed candles"
        return base

    result = _analyze(candles)
    base.update(result)
    direction = result["direction"]
    base["agreement"] = max(result["up_score"], result["down_score"])

    if direction == "WAIT":
        base["note"] = "WAIT - balanced market"
        return base

    if (result["confidence"] < MIN_CONFIDENCE or
            result["margin"] < MIN_MARGIN):
        base["note"] = "WAIT - confirmation is not strong enough"
        return base

    base["signal"] = direction
    if (result["confidence"] >= CONFIRMED_CONFIDENCE and
            result["margin"] >= CONFIRMED_MARGIN):
        base["status"] = "CONFIRMED"
        base["note"] = f"{direction} - strong technical agreement"
    else:
        base["status"] = "PREVIEW"
        base["note"] = f"{direction} - moderate technical agreement"
    return base


def scan(assets=None, feed=None, engine="hybrid", top=100,
         include_neutral=True, period=PERIOD, **kwargs):
    if feed is None:
        return []
    if assets is None:
        assets = getattr(feed, "assets", []) or getattr(feed, "pairs", []) or []
    output = []
    for pair in list(assets)[:max(1, int(top))]:
        try:
            item = analyze_pair(pair, feed, period)
            if include_neutral or item["signal"] != "WAIT":
                output.append(item)
        except Exception as exc:
            output.append({
                "pair": pair, "timeframe": "M1", "period": period,
                "status": "ERROR", "signal": "WAIT", "direction": "WAIT",
                "confidence": 0.0, "agreement": 0.0,
                "note": str(exc)[:180], "timestamp": int(time.time())
            })
    output.sort(key=lambda x: (
        x.get("status") == "ERROR",
        x.get("status") == "WAIT",
        -_num(x.get("confidence"))
    ))
    return output


def scan_all(assets=None, feed=None, engine="hybrid", top=100,
             include_neutral=True, period=PERIOD, **kwargs):
    return scan(assets=assets, feed=feed, engine=engine, top=top,
                include_neutral=include_neutral, period=period, **kwargs)