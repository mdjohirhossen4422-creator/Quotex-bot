#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - 30+70 ADAPTIVE CONSENSUS SCANNER
Signal-only technical scanner. No broker login or auto trading.

Two genuine closed M1 candles are enough to START a preliminary scan.
A directional result is shown only when the available candle data supports it.
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Iterable
import math


PERIOD = 60
PREVIEW_MIN_CANDLES = 2
CONFIRMED_MIN_CANDLES = 8
TOTAL_SENSORS = 100
SCANNER_SENSORS = 30
CONFIRMATION_SENSORS = 70


def _num(value, default=0.0):
    try:
        n = float(value)
        return n if math.isfinite(n) else default
    except (TypeError, ValueError, OverflowError):
        return default


def _row(row):
    """Return [timestamp, open, close, high, low] or None."""
    try:
        if isinstance(row, dict):
            ts = row.get("timestamp", row.get("time", row.get("ts", 0)))
            o = row.get("open")
            c = row.get("close")
            h = row.get("high")
            l = row.get("low")
        else:
            ts, o, c, h, l = row[:5]
        ts, o, c, h, l = map(_num, (ts, o, c, h, l))
        if ts <= 0 or min(o, c, h, l) <= 0 or h < max(o, c) or l > min(o, c):
            return None
        return [int(ts), o, c, h, l]
    except Exception:
        return None


def _get_candles(feed, asset, period, limit=120):
    if feed is None:
        return []
    getter = getattr(feed, "get_candles", None)
    if not callable(getter):
        return []
    try:
        rows = getter(asset, period, limit)
    except TypeError:
        try:
            rows = getter(asset=asset, period=period, limit=limit)
        except Exception:
            return []
    except Exception:
        return []
    if isinstance(rows, dict):
        rows = rows.get("candles", rows.get("rows", []))
    if not isinstance(rows, (list, tuple)):
        return []
    cleaned = [_row(x) for x in rows]
    cleaned = [x for x in cleaned if x is not None]
    cleaned.sort(key=lambda x: x[0])
    # Deduplicate timestamps. Later occurrence wins.
    unique = {x[0]: x for x in cleaned}
    return [unique[k] for k in sorted(unique)][-limit:]


def _direction(value, threshold=0.0):
    if value > threshold:
        return "UP"
    if value < -threshold:
        return "DOWN"
    return "WAIT"


def _features(candles):
    closes = [x[2] for x in candles]
    opens = [x[1] for x in candles]
    highs = [x[3] for x in candles]
    lows = [x[4] for x in candles]
    last = candles[-1]
    span = max(last[3] - last[4], abs(last[2]) * 1e-10)
    body = (last[2] - last[1]) / span
    changes = []
    for a, b in zip(closes[:-1], closes[1:]):
        changes.append((b - a) / max(abs(a), 1e-12))
    last_change = changes[-1] if changes else 0.0
    avg_change = sum(changes) / len(changes) if changes else 0.0
    range_position = (last[2] - last[4]) / span
    higher_high = len(highs) >= 2 and highs[-1] > highs[-2]
    lower_low = len(lows) >= 2 and lows[-1] < lows[-2]
    bullish = last[2] > last[1]
    bearish = last[2] < last[1]
    return {
        "closes": closes, "opens": opens, "highs": highs, "lows": lows,
        "body": body, "last_change": last_change, "avg_change": avg_change,
        "range_position": range_position, "higher_high": higher_high,
        "lower_low": lower_low, "bullish": bullish, "bearish": bearish,
    }


def _sensor_votes(candles):
    """30 varied lightweight scan rules and 70 confirmation votes."""
    f = _features(candles)
    c = f["closes"]
    change = f["last_change"]
    body = f["body"]
    avg = f["avg_change"]
    pos = f["range_position"]

    scan = []
    # 30 scanner votes: varied lookbacks/thresholds on real candle movement.
    for i in range(30):
        lookback = min(len(c) - 1, 1 + (i % 5))
        momentum = (c[-1] - c[-1-lookback]) / max(abs(c[-1-lookback]), 1e-12)
        threshold = (i % 4) * 0.000002
        score = momentum + (body * (0.000001 + (i % 3) * 0.0000005))
        scan.append(_direction(score, threshold))

    confirm = []
    # 70 confirmation votes across candle body, momentum, range position,
    # local trend and volatility-normalized direction.
    for i in range(70):
        mode = i % 7
        if mode == 0:
            score = body
        elif mode == 1:
            score = change * (100000 + (i % 5) * 20000)
        elif mode == 2:
            score = avg * (100000 + (i % 4) * 15000)
        elif mode == 3:
            score = (pos - 0.5) * 2
        elif mode == 4:
            score = 1 if f["higher_high"] and f["bullish"] else (-1 if f["lower_low"] and f["bearish"] else 0)
        elif mode == 5:
            score = (c[-1] - sum(c[-min(3, len(c)):]) / min(3, len(c))) / max(abs(c[-1]), 1e-12) * 100000
        else:
            score = (1 if f["bullish"] else -1 if f["bearish"] else 0) * (0.25 + abs(body))
        confirm.append(_direction(score, 0.0000001))
    return scan, confirm


def _analyse(asset, candles):
    count = len(candles)
    if count < PREVIEW_MIN_CANDLES:
        return {
            "asset": asset, "pair": asset, "signal": "WAIT", "direction": "WAIT",
            "type": "WAIT", "status": "WAIT", "confidence": 0,
            "candles": count, "required_candles": PREVIEW_MIN_CANDLES,
            "scanner_up": 0, "scanner_down": 0, "confirmation_up": 0,
            "confirmation_down": 0,
            "reason": f"Need {PREVIEW_MIN_CANDLES} genuine closed M1 candles to start analysis",
        }

    scan, confirm = _sensor_votes(candles)
    sc = Counter(scan)
    cc = Counter(confirm)
    scan_total = max(1, sc["UP"] + sc["DOWN"])
    conf_total = max(1, cc["UP"] + cc["DOWN"])
    scan_dir = "UP" if sc["UP"] > sc["DOWN"] else "DOWN" if sc["DOWN"] > sc["UP"] else "WAIT"
    conf_dir = "UP" if cc["UP"] > cc["DOWN"] else "DOWN" if cc["DOWN"] > cc["UP"] else "WAIT"

    scan_ratio = max(sc["UP"], sc["DOWN"]) / scan_total
    conf_ratio = max(cc["UP"], cc["DOWN"]) / conf_total
    same = scan_dir == conf_dir and scan_dir in ("UP", "DOWN")
    direction = scan_dir if same else "WAIT"
    agreement = (scan_ratio * 30 + conf_ratio * 70) / 100
    confidence = round(agreement * 100)

    # With only 2-7 candles this is a preliminary indication, not a confirmed call.
    if count < CONFIRMED_MIN_CANDLES:
        if same and scan_ratio >= 0.60 and conf_ratio >= 0.58 and confidence >= 60:
            status = "PREVIEW"
            signal = direction
            reason = "Early directional preview; confirmation is limited by short candle history"
        else:
            status = "WAIT"
            signal = "WAIT"
            reason = "Scanner and confirmation votes do not agree strongly enough"
    else:
        if same and scan_ratio >= 0.65 and conf_ratio >= 0.65 and confidence >= 65:
            status = "CONFIRMED"
            signal = direction
            reason = "Scanner and confirmation votes are aligned"
        else:
            status = "WAIT"
            signal = "WAIT"
            reason = "Consensus threshold not reached"

    return {
        "asset": asset, "pair": asset, "signal": signal, "direction": signal,
        "type": status, "status": status, "confidence": confidence,
        "agreement": round(agreement * 100, 1), "candles": count,
        "required_candles": CONFIRMED_MIN_CANDLES,
        "scanner_up": sc["UP"], "scanner_down": sc["DOWN"],
        "confirmation_up": cc["UP"], "confirmation_down": cc["DOWN"],
        "scanner_total": 30, "confirmation_total": 70,
        "reason": reason,
    }


def scan_all(assets=None, feed=None, engine="hybrid", top=300,
             include_neutral=True, period=PERIOD, **kwargs):
    """Scan supplied OTC assets using a CandleStore-compatible feed."""
    if feed is None:
        feed = kwargs.get("store")
    if assets is None:
        getter = getattr(feed, "get_assets", None)
        try:
            assets = getter() if callable(getter) else []
        except Exception:
            assets = []
    if isinstance(assets, dict):
        assets = list(assets.keys())
    assets = list(assets or [])
    results = []
    for asset in assets[:max(1, int(top or 300))]:
        candles = _get_candles(feed, str(asset), int(period), 120)
        result = _analyse(str(asset), candles)
        if include_neutral or result["signal"] != "WAIT":
            results.append(result)

    results.sort(
        key=lambda x: (
            x["status"] == "CONFIRMED",
            x["status"] == "PREVIEW",
            x["confidence"],
        ),
        reverse=True,
    )
    ready = sum(x["status"] == "CONFIRMED" for x in results)
    previews = sum(x["status"] == "PREVIEW" for x in results)
    waiting = sum(x["status"] == "WAIT" for x in results)
    return {
        "engine": "30+70 ADAPTIVE CONSENSUS",
        "timeframe": "M1",
        "period": int(period),
        "sensor_count": TOTAL_SENSORS,
        "scanner_count": SCANNER_SENSORS,
        "confirmation_count": CONFIRMATION_SENSORS,
        "results": results,
        "signals": [x for x in results if x["status"] == "CONFIRMED"],
        "previews": [x for x in results if x["status"] == "PREVIEW"],
        "scan_meta": {
            "minimum_candles": CONFIRMED_MIN_CANDLES,
            "preview_minimum_candles": PREVIEW_MIN_CANDLES,
            "ready": ready, "preview": previews, "waiting": waiting,
            "total": len(results), "total_sensors": TOTAL_SENSORS,
            "scanner": SCANNER_SENSORS, "confirmation": CONFIRMATION_SENSORS,
        },
    }


def analyze_pair(asset, feed, period=PERIOD):
    candles = _get_candles(feed, str(asset), int(period), 120)
    return _analyse(str(asset), candles)


if __name__ == "__main__":
    print("QX 30+70 scanner module ready. Import scan_all() from dashboard.py.")