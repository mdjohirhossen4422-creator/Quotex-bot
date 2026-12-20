#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - transparent 30 scanner + 70 confirmation engine.
Signal-only. This is a statistical rules engine, not a trained AI model.
"""
from __future__ import annotations
from dataclasses import dataclass, asdict
from typing import Any, Iterable
import math
import time

TARGET_PAIRS = ("USDBDT_otc", "AUDCHF_otc")
PERIOD = 60
MIN_CANDLES = 20

def _num(v, default=0.0):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default

def _candle(row):
    """Normalize dict or tuple candle formats to (ts,o,h,l,c,v)."""
    if isinstance(row, dict):
        ts = row.get("timestamp", row.get("ts", row.get("time", 0)))
        o = row.get("open", row.get("o", 0))
        h = row.get("high", row.get("h", 0))
        l = row.get("low", row.get("l", 0))
        c = row.get("close", row.get("c", 0))
        v = row.get("volume", row.get("v", 0))
    else:
        a = list(row)
        # Store schema: timestamp, open, high, low, close, volume.
        if len(a) >= 5:
            ts, o, h, l, c = a[:5]
            v = a[5] if len(a) > 5 else 0
        else:
            raise ValueError("Unsupported candle row")
    return (_num(ts), _num(o), _num(h), _num(l), _num(c), _num(v))

def _ema(values, period):
    if not values: return 0.0
    k = 2.0 / (period + 1.0)
    result = values[0]
    for value in values[1:]:
        result = value * k + result * (1-k)
    return result

def _rsi(closes, period=14):
    if len(closes) < period + 1: return 50.0
    changes = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    gains = sum(max(x, 0) for x in changes[-period:]) / period
    losses = sum(max(-x, 0) for x in changes[-period:]) / period
    if losses == 0: return 100.0 if gains else 50.0
    return 100 - 100/(1 + gains/losses)

def analyze_pair(asset: str, feed: Any, period: int = PERIOD) -> dict:
    try:
        raw = feed.get_candles(asset, period=period, limit=120)
        candles = [_candle(x) for x in (raw or [])]
        candles.sort(key=lambda x: x[0])
        # Drop a currently-forming candle when its timestamp is in this minute.
        if len(candles) >= 2 and candles[-1][0] >= int(time.time() // period) * period:
            candles = candles[:-1]
        if len(candles) < MIN_CANDLES:
            return {"asset": asset, "direction": "WAIT", "status": "WAIT",
                    "confidence": 0, "agreement": 0, "candles": len(candles),
                    "reason": f"Need {MIN_CANDLES} completed candles; have {len(candles)}"}
        closes = [x[4] for x in candles]
        opens = [x[1] for x in candles]
        highs = [x[2] for x in candles]
        lows = [x[3] for x in candles]
        up_s = down_s = 0.0
        up_c = down_c = 0.0
        # 30 scanner points: trend, momentum, RSI, candle structure, breakout.
        fast, slow = _ema(closes[-30:], 5), _ema(closes[-50:], 13)
        if fast > slow: up_s += 8
        elif fast < slow: down_s += 8
        momentum = closes[-1] - closes[-4]
        if momentum > 0: up_s += 7
        elif momentum < 0: down_s += 7
        rsi = _rsi(closes)
        if 50 < rsi < 72: up_s += 6
        elif 28 < rsi < 50: down_s += 6
        body = closes[-1] - opens[-1]
        if body > 0: up_s += 5
        elif body < 0: down_s += 5
        if closes[-1] > max(highs[-8:-1]): up_s += 4
        elif closes[-1] < min(lows[-8:-1]): down_s += 4
        # 70 confirmation points: independent confirmation checks.
        if closes[-1] > _ema(closes[-20:], 9): up_c += 12
        else: down_c += 12
        if closes[-1] > closes[-2]: up_c += 10
        elif closes[-1] < closes[-2]: down_c += 10
        if closes[-1] > closes[-5]: up_c += 9
        elif closes[-1] < closes[-5]: down_c += 9
        # Consecutive candle direction.
        recent = [closes[i] - opens[i] for i in range(-4, 0)]
        pos, neg = sum(x > 0 for x in recent), sum(x < 0 for x in recent)
        if pos >= 3: up_c += 10
        elif neg >= 3: down_c += 10
        # Volatility-adjusted location in recent range.
        rng_hi, rng_lo = max(highs[-12:]), min(lows[-12:])
        location = (closes[-1]-rng_lo)/(rng_hi-rng_lo) if rng_hi > rng_lo else .5
        if location > .62: up_c += 9
        elif location < .38: down_c += 9
        # Candle close location and wick rejection.
        last_range = max(highs[-1]-lows[-1], 1e-12)
        close_pos = (closes[-1]-lows[-1])/last_range
        if close_pos > .7: up_c += 10
        elif close_pos < .3: down_c += 10
        # EMA alignment.
        e8, e21 = _ema(closes[-30:], 8), _ema(closes[-40:], 21)
        if e8 > e21: up_c += 10
        elif e8 < e21: down_c += 10

        scanner_total = up_s + down_s
        confirm_total = up_c + down_c
        up_total, down_total = up_s + up_c, down_s + down_c
        total = max(up_total + down_total, 1)
        agreement = round(100 * max(up_total, down_total) / total)
        margin = abs(up_total - down_total)
        direction = "UP" if up_total > down_total else "DOWN" if down_total > up_total else "WAIT"
        confidence = min(95, round(50 + 45 * margin / max(total, 1)))
        # Require both stages to lean the same way and a meaningful margin.
        scanner_dir = "UP" if up_s > down_s else "DOWN" if down_s > up_s else "WAIT"
        confirm_dir = "UP" if up_c > down_c else "DOWN" if down_c > up_c else "WAIT"
        if direction == "WAIT" or scanner_dir != direction or confirm_dir != direction or confidence < 58:
            status, direction = "WAIT", "WAIT"
            reason = "Scanner and confirmation are mixed or weak"
        else:
            status, reason = "CONFIRMED", "30 scanner + 70 confirmation agree"
        return {
            "asset": asset, "direction": direction, "status": status,
            "confidence": confidence if status == "CONFIRMED" else 0,
            "agreement": agreement, "scanner_up": round(up_s,1),
            "scanner_down": round(down_s,1), "confirmation_up": round(up_c,1),
            "confirmation_down": round(down_c,1), "rsi": round(rsi,1),
            "candles": len(candles), "reason": reason,
            "candle_timestamp": int(candles[-1][0])
        }
    except Exception as exc:
        return {"asset": asset, "direction": "WAIT", "status": "WAIT",
                "confidence": 0, "agreement": 0, "candles": 0,
                "reason": f"Analysis error: {type(exc).__name__}: {exc}"}

def scan_all(assets=None, feed=None, engine="hybrid", top=20, include_neutral=True, period=PERIOD):
    selected = list(assets or TARGET_PAIRS)
    results = [analyze_pair(a, feed, period) for a in selected]
    results.sort(key=lambda x: (x.get("status") == "CONFIRMED", x.get("confidence", 0)), reverse=True)
    return {"results": results[:top], "scanned": len(results), "engine": "30 SCANNER + 70 CONFIRMATION"}