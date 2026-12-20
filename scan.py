#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - M1 OTC SIGNAL ENGINE
30 scanner votes + 70 confirmation votes.
Transparent technical/statistical rules; not a trained AI model.
No broker login, no auto trading, and no guaranteed accuracy.

Interface expected by dashboard.py:
    from scan import analyze_pair
    result = analyze_pair(asset, feed, period=60)

The engine needs completed OHLC candles. It supports common dict and tuple/list
candle formats and returns WAIT when data is missing or insufficient.
"""

from __future__ import annotations

import math
from statistics import mean, pstdev


# ----------------------------- configuration -----------------------------

MIN_CANDLES = 35
MIN_CONFIDENCE = 58.0
MIN_MARGIN = 8.0
MIN_AGREEMENT = 0.56
MAX_CANDLES = 180

# Weighted vote groups sum to 30 scanner votes and 70 confirmation votes.
SCANNER_WEIGHTS = {
    "ema_trend": 5,
    "sma_trend": 4,
    "momentum": 4,
    "rsi": 4,
    "macd": 4,
    "breakout": 3,
    "candle_body": 3,
    "range_position": 3,
}
CONFIRM_WEIGHTS = {
    "trend_strength": 10,
    "higher_lows": 8,
    "lower_highs": 8,
    "volatility": 7,
    "volume_proxy": 5,
    "wick_rejection": 8,
    "multi_window": 10,
    "mean_reversion": 7,
    "noise_filter": 7,
}


def _num(value):
    try:
        x = float(value)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def _read_candle(row):
    """Return (open, high, low, close, volume, timestamp)."""
    if isinstance(row, dict):
        def pick(*names):
            for name in names:
                if row.get(name) is not None:
                    return row.get(name)
            return None

        o = _num(pick("open", "o"))
        h = _num(pick("high", "h"))
        l = _num(pick("low", "l"))
        c = _num(pick("close", "c"))
        v = _num(pick("volume", "vol", "v", "tick_volume"))
        t = pick("time", "timestamp", "from", "at", "start")
        if c is None:
            return None
        if o is None:
            o = c
        if h is None:
            h = max(o, c)
        if l is None:
            l = min(o, c)
        return o, max(h, o, c), min(l, o, c), c, v, t

    if isinstance(row, (list, tuple)):
        # Common layouts:
        # [timestamp, open, close, high, low, ...]
        # [timestamp, open, high, low, close, ...]
        # [open, high, low, close, ...]
        if len(row) >= 5:
            vals = [_num(x) for x in row[:5]]
            if any(x is None for x in vals[1:5]):
                return None
            # Most candle-store implementations in this project use
            # [timestamp, open, close, high, low].
            t, o, c, h, l = row[:5]
            o, h, l, c = map(_num, (o, h, l, c))
            v = _num(row[5]) if len(row) > 5 else None
            if all(x is not None for x in (o, h, l, c)):
                return o, max(h, o, c), min(l, o, c), c, v, t
        if len(row) >= 4:
            o, h, l, c = map(_num, row[:4])
            if all(x is not None for x in (o, h, l, c)):
                v = _num(row[4]) if len(row) > 4 else None
                return o, max(h, o, c), min(l, o, c), c, v, None
    return None


def _load_candles(feed, asset, period):
    candidates = []
    for obj in (feed, getattr(feed, "store", None)):
        if obj is None:
            continue
        for method_name in ("get_candles", "candles", "load_candles"):
            method = getattr(obj, method_name, None)
            if not callable(method):
                continue
            for args, kwargs in (
                ((asset, period, MAX_CANDLES), {}),
                ((asset, period), {"limit": MAX_CANDLES}),
                ((asset,), {"period": period, "limit": MAX_CANDLES}),
                ((asset,), {"timeframe": period, "limit": MAX_CANDLES}),
            ):
                try:
                    result = method(*args, **kwargs)
                    if result:
                        candidates = list(result)
                        break
                except TypeError:
                    continue
                except Exception:
                    continue
            if candidates:
                break
        if candidates:
            break
    parsed = []
    for row in candidates:
        candle = _read_candle(row)
        if candle:
            parsed.append(candle)
    # Remove consecutive duplicate timestamps, if present.
    out = []
    last_ts = object()
    for candle in parsed:
        ts = candle[5]
        if ts is not None and ts == last_ts:
            out[-1] = candle
            continue
        out.append(candle)
        last_ts = ts
    return out[-MAX_CANDLES:]


def _ema(values, period):
    if not values:
        return []
    alpha = 2.0 / (period + 1.0)
    result = [values[0]]
    for value in values[1:]:
        result.append(alpha * value + (1 - alpha) * result[-1])
    return result


def _sma(values, period):
    if len(values) < period:
        return None
    return mean(values[-period:])


def _rsi(values, period=14):
    if len(values) <= period:
        return 50.0
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(x, 0.0) for x in changes[-period:]]
    losses = [max(-x, 0.0) for x in changes[-period:]]
    avg_gain, avg_loss = mean(gains), mean(losses)
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _vote(score, weight, threshold=0.0):
    if score > threshold:
        return weight
    if score < -threshold:
        return -weight
    return 0


def _safe_ratio(a, b, default=0.0):
    return a / b if abs(b) > 1e-12 else default


def _analyze(candles):
    opens = [x[0] for x in candles]
    highs = [x[1] for x in candles]
    lows = [x[2] for x in candles]
    closes = [x[3] for x in candles]
    volumes = [x[4] for x in candles]

    last = closes[-1]
    prev = closes[-2]
    ranges = [max(h - l, abs(h - c), abs(l - c), 1e-12)
              for h, l, c in zip(highs, lows, closes)]
    candle_range = ranges[-1]
    body = last - opens[-1]
    body_ratio = abs(body) / candle_range
    upper_wick = highs[-1] - max(opens[-1], last)
    lower_wick = min(opens[-1], last) - lows[-1]

    e8, e13, e21, e34 = (_ema(closes, n) for n in (8, 13, 21, 34))
    rsi = _rsi(closes)
    macd_line = _ema(closes, 12)[-1] - _ema(closes, 26)[-1]
    macd_signal_series = _ema(
        [a - b for a, b in zip(_ema(closes, 12), _ema(closes, 26))], 9
    )
    macd_hist = macd_line - macd_signal_series[-1]

    atr = mean(ranges[-14:])
    atr_pct = _safe_ratio(atr, abs(last), 0.0)
    returns = [
        _safe_ratio(closes[i] - closes[i - 1], abs(closes[i - 1]), 0.0)
        for i in range(max(1, len(closes) - 20), len(closes))
    ]
    noise = pstdev(returns) if len(returns) > 1 else 0.0

    scanner = {}
    confirm = {}

    # 30 scanner votes.
    scanner["ema_trend"] = _vote(e8[-1] - e21[-1], 5, atr * 0.025)
    scanner["sma_trend"] = _vote(
        _sma(closes, 5) - _sma(closes, 20), 4, atr * 0.02
    )
    scanner["momentum"] = _vote(last - closes[-4], 4, atr * 0.06)
    scanner["rsi"] = 4 if 52 <= rsi <= 72 else (-4 if 28 <= rsi <= 48 else 0)
    scanner["macd"] = _vote(macd_hist, 4, atr * 0.005)
    prior_high = max(highs[-21:-1])
    prior_low = min(lows[-21:-1])
    scanner["breakout"] = 3 if last > prior_high else (-3 if last < prior_low else 0)
    scanner["candle_body"] = _vote(body, 3, candle_range * 0.12)
    mid = (max(highs[-20:]) + min(lows[-20:])) / 2
    scanner["range_position"] = _vote(last - mid, 3, atr * 0.04)

    # 70 confirmation votes.
    trend_gap = e13[-1] - e34[-1]
    confirm["trend_strength"] = _vote(trend_gap, 10, atr * 0.04)

    recent_lows = lows[-6:]
    recent_highs = highs[-6:]
    higher_low = recent_lows[-1] > min(recent_lows[:-1])
    lower_high = recent_highs[-1] < max(recent_highs[:-1])
    confirm["higher_lows"] = 8 if higher_low and last >= prev else 0
    confirm["lower_highs"] = -8 if lower_high and last <= prev else 0

    # A very small range often means weak direction; large volatility is not
    # automatically bullish or bearish, so this vote confirms direction only
    # when current movement agrees with the recent trend.
    vol_ok = atr_pct > 0 and noise < max(atr_pct * 0.9, 1e-8)
    confirm["volatility"] = _vote(last - closes[-5], 7, atr * 0.08) if vol_ok else 0

    valid_vol = [v for v in volumes if v is not None and v > 0]
    if len(valid_vol) >= 8:
        avg_vol = mean(valid_vol[-8:-1])
        confirm["volume_proxy"] = _vote(body, 5, candle_range * 0.1) if volumes[-1] and volumes[-1] >= avg_vol else 0
    else:
        confirm["volume_proxy"] = 0

    # Wick rejection: long lower wick supports UP; long upper wick supports DOWN.
    confirm["wick_rejection"] = (
        8 if lower_wick > candle_range * 0.48 and body >= 0 else
        -8 if upper_wick > candle_range * 0.48 and body <= 0 else 0
    )

    short_move = closes[-1] - closes[-4]
    medium_move = closes[-1] - closes[-9]
    long_move = closes[-1] - closes[-21]
    multi_score = (
        (1 if short_move > 0 else -1 if short_move < 0 else 0) +
        (1 if medium_move > 0 else -1 if medium_move < 0 else 0) +
        (1 if long_move > 0 else -1 if long_move < 0 else 0)
    )
    confirm["multi_window"] = _vote(multi_score, 10, 0.5)

    # Mean-reversion vote is deliberately small and activates only at extremes.
    confirm["mean_reversion"] = (
        7 if rsi < 25 and last >= prev else
        -7 if rsi > 75 and last <= prev else 0
    )

    # Penalize unstable/noisy candles; no direction vote when current body is tiny.
    if body_ratio < 0.12 or noise > max(atr_pct * 1.8, 1e-7):
        confirm["noise_filter"] = 0
    else:
        confirm["noise_filter"] = _vote(body, 7, candle_range * 0.18)

    scan_score = sum(scanner.values())
    confirm_score = sum(confirm.values())
    combined = scan_score + confirm_score
    max_total = sum(SCANNER_WEIGHTS.values()) + sum(CONFIRM_WEIGHTS.values())
    normalized = 100.0 * combined / max_total

    up_votes = sum(v for v in list(scanner.values()) + list(confirm.values()) if v > 0)
    down_votes = sum(-v for v in list(scanner.values()) + list(confirm.values()) if v < 0)
    total_cast = up_votes + down_votes
    agreement = max(up_votes, down_votes) / total_cast if total_cast else 0.0

    direction = "UP" if combined > 0 else "DOWN" if combined < 0 else "WAIT"
    confidence = min(95.0, 50.0 + abs(normalized) * 0.45 + max(0.0, agreement - 0.5) * 35.0)

    # Avoid forcing a trade in sideways/contradictory conditions.
    if (
        direction == "WAIT"
        or abs(normalized) < MIN_MARGIN
        or confidence < MIN_CONFIDENCE
        or agreement < MIN_AGREEMENT
    ):
        direction = "WAIT"
        status = "WAIT"
    else:
        status = "CONFIRMED" if confidence >= 70 and agreement >= 0.68 else "PREVIEW"

    return {
        "direction": direction,
        "signal": direction,
        "status": status,
        "confidence": round(confidence, 1),
        "agreement": round(agreement * 100, 1),
        "scanner_up": sum(v for v in scanner.values() if v > 0),
        "scanner_down": sum(-v for v in scanner.values() if v < 0),
        "confirmation_up": sum(v for v in confirm.values() if v > 0),
        "confirmation_down": sum(-v for v in confirm.values() if v < 0),
        "scanner_score": scan_score,
        "confirmation_score": confirm_score,
        "rsi": round(rsi, 2),
        "atr_percent": round(atr_pct * 100, 5),
        "candle_count": len(candles),
        "detail": "30 scanner + 70 confirmation weighted technical votes",
        "sensors": {
            "scanner": scanner,
            "confirmation": confirm,
        },
    }


def analyze_pair(asset, feed, period=60):
    """Analyze one OTC pair and return a dashboard-compatible result."""
    asset = str(asset or "")
    if not asset.lower().endswith("_otc"):
        return {
            "asset": asset, "direction": "WAIT", "signal": "WAIT",
            "status": "WAIT", "confidence": 0.0,
            "detail": "Only OTC pairs are enabled.",
        }

    candles = _load_candles(feed, int(period))
    if len(candles) < MIN_CANDLES:
        return {
            "asset": asset, "direction": "WAIT", "signal": "WAIT",
            "status": "WAIT", "confidence": 0.0,
            "candle_count": len(candles),
            "required_candles": MIN_CANDLES,
            "detail": f"Need at least {MIN_CANDLES} valid M1 candles; received {len(candles)}.",
        }

    result = _analyze(candles)
    result["asset"] = asset
    result["period"] = int(period)
    result["timeframe"] = "M1" if int(period) == 60 else f"{int(period)}s"
    return result


def scan_all(assets, feed, engine="hybrid", top=100, include_neutral=True, period=60):
    """Compatibility wrapper for older dashboard versions."""
    results = []
    for asset in list(assets or [])[:max(1, int(top))]:
        try:
            item = analyze_pair(asset, feed, period=period)
        except Exception as exc:
            item = {
                "asset": asset, "direction": "WAIT", "signal": "WAIT",
                "status": "WAIT", "confidence": 0.0, "detail": str(exc),
            }
        if include_neutral or item.get("direction") != "WAIT":
            results.append(item)
    results.sort(
        key=lambda x: (x.get("direction") != "WAIT", x.get("confidence", 0)),
        reverse=True,
    )
    return {
        "engine": "30 SCANNER + 70 CONFIRMATION",
        "period": int(period),
        "scanned": len(results),
        "results": results,
    }