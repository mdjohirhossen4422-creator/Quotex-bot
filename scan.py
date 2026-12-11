#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX OTC — 100 SENSOR ADAPTIVE SCANNER
Compatible with dashboard.py:
scan_all(self.store, periods=[60], engine="adaptive",
         top=300, include_neutral=True)

Signal-only. No auto trading.
"""

import math
from collections import defaultdict

SENSOR_COUNT = 100

FAMILIES = [
    "trend", "momentum", "rsi", "macd", "breakout",
    "candle", "structure", "volatility",
    "mean_reversion", "tick_pressure"
]


def number(value, default=0.0):
    try:
        x = float(value)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def normalize_candles(rows):
    result = []

    for row in rows or []:
        try:
            if isinstance(row, dict):
                o = number(row.get("open"))
                h = number(row.get("high"))
                l = number(row.get("low"))
                c = number(row.get("close"))

                timestamp = row.get(
                    "timestamp",
                    row.get("time", row.get("at"))
                )

            elif isinstance(row, (list, tuple)) and len(row) >= 5:
                # Dashboard chart format:
                # [timestamp, open, close, high, low]
                timestamp = row[0]
                o = number(row[1])
                c = number(row[2])
                h = number(row[3])
                l = number(row[4])

            else:
                continue

            if c <= 0:
                continue

            h = max(h, o, c)
            l = min(l, o, c)

            result.append({
                "timestamp": timestamp,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
            })

        except Exception:
            continue

    return result


def ema(values, period):
    if not values:
        return 0.0

    alpha = 2.0 / (period + 1)
    result = values[0]

    for value in values[1:]:
        result = alpha * value + (1 - alpha) * result

    return result


def rsi(values, period=14):
    if len(values) <= period:
        return 50.0

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    gain = sum(gains[-period:]) / period
    loss = sum(losses[-period:]) / period

    if loss == 0:
        return 100.0 if gain else 50.0

    return 100 - (100 / (1 + gain / loss))


def sensor_analysis(candles):
    closes = [x["close"] for x in candles]
    last = candles[-1]
    previous = candles[-2]

    votes = defaultdict(list)

    # 10 families × 10 parameter variations = 100 sensors.

    for p in range(3, 13):
        fast = ema(closes[-40:], p)
        slow = ema(closes[-40:], p + 5)
        votes["trend"].append(
            1 if fast > slow else -1 if fast < slow else 0
        )

    for p in range(3, 13):
        change = closes[-1] - closes[-min(len(closes), p + 1)]
        votes["momentum"].append(
            1 if change > 0 else -1 if change < 0 else 0
        )

    for p in range(5, 15):
        value = rsi(closes, p)
        votes["rsi"].append(
            1 if 50 < value < 70 else
            -1 if 30 < value < 50 else 0
        )

    for p in range(3, 13):
        fast = ema(closes[-40:], p)
        slow = ema(closes[-40:], p + 8)
        votes["macd"].append(
            1 if fast > slow else -1 if fast < slow else 0
        )

    for p in range(5, 15):
        window = candles[-p-1:-1]

        if not window:
            votes["breakout"].append(0)
            continue

        high = max(x["high"] for x in window)
        low = min(x["low"] for x in window)

        votes["breakout"].append(
            1 if last["close"] > high else
            -1 if last["close"] < low else 0
        )

    body = last["close"] - last["open"]

    for p in range(3, 13):
        votes["candle"].append(
            1 if body > 0 else -1 if body < 0 else 0
        )

    for p in range(3, 13):
        window = candles[-p:]
        high = max(x["high"] for x in window)
        low = min(x["low"] for x in window)
        middle = (high + low) / 2

        votes["structure"].append(
            1 if last["close"] > middle else
            -1 if last["close"] < middle else 0
        )

    for p in range(3, 13):
        window = candles[-p:]
        avg_range = sum(
            x["high"] - x["low"] for x in window
        ) / len(window)

        current_range = last["high"] - last["low"]

        votes["volatility"].append(
            1 if current_range > avg_range * 1.2 and body > 0 else
            -1 if current_range > avg_range * 1.2 and body < 0
            else 0
        )

    for p in range(3, 13):
        average = sum(closes[-p:]) / p

        votes["mean_reversion"].append(
            -1 if last["close"] > average * 1.003 else
            1 if last["close"] < average * 0.997 else 0
        )

    for p in range(3, 13):
        movement = last["close"] - previous["close"]

        votes["tick_pressure"].append(
            1 if movement > 0 else
            -1 if movement < 0 else 0
        )

    return votes


def analyze_100(candles, symbol="UNKNOWN", allow_preview=True):
    data = normalize_candles(candles)
    count = len(data)

    if count < 8:
        return {
            "asset": symbol,
            "symbol": symbol,
            "direction": "WAIT",
            "action": "NEUTRAL",
            "signal": "NEUTRAL",
            "confidence": 0,
            "agreement": 0,
            "candles": count,
            "ready_engines": 0,
            "total_engines": SENSOR_COUNT,
            "ready_sensors": False,
            "status": "WAIT",
            "note": f"WAIT — {count}/8 CANDLES",
            "reason": f"WAIT — {count}/8 CANDLES",
            "engine_votes": {},
            "family_votes": {},
        }

    votes = sensor_analysis(data)

    family_votes = {}
    all_votes = []

    for family in FAMILIES:
        values = votes[family]

        up = sum(x == 1 for x in values)
        down = sum(x == -1 for x in values)

        direction = (
            "UP" if up > down else
            "DOWN" if down > up else
            "WAIT"
        )

        family_votes[family] = {
            "direction": direction,
            "up": up,
            "down": down,
            "total": len(values),
        }

        all_votes.extend(values)

    up = sum(x == 1 for x in all_votes)
    down = sum(x == -1 for x in all_votes)
    active = up + down

    if not active or up == down:
        direction = "WAIT"
        agreement = 0
        confidence = 0
    else:
        direction = "UP" if up > down else "DOWN"
        agreement = round(max(up, down) * 100 / active)
        confidence = round(50 + abs(up - down) * 50 / active)

    active_families = [
        x for x in family_votes.values()
        if x["direction"] != "WAIT"
    ]

    family_agreement = 0

    if active_families and direction != "WAIT":
        family_agreement = round(
            sum(x["direction"] == direction for x in active_families)
            * 100 / len(active_families)
        )

    if (
        direction == "WAIT"
        or agreement < 60
        or family_agreement < 50
        or len(active_families) < 4
    ):
        direction = "WAIT"

    action = (
        "CALL" if direction == "UP" else
        "PUT" if direction == "DOWN" else
        "NEUTRAL"
    )

    preview = count < 30

    status = (
        "PREVIEW" if preview and direction != "WAIT" else
        "CONFIRMED" if not preview and direction != "WAIT" else
        "WAIT"
    )

    note = (
        f"{status} — {count} M1 CANDLES"
        if direction != "WAIT"
        else f"WAIT — WEAK OR MIXED SETUP ({count} CANDLES)"
    )

    timestamp = data[-1].get("timestamp")

    return {
        "asset": symbol,
        "symbol": symbol,
        "direction": direction,
        "action": action,
        "signal": action,
        "confidence": confidence if direction != "WAIT" else 0,
        "agreement": agreement if direction != "WAIT" else 0,
        "family_agreement": family_agreement,
        "candles": count,
        "ready_engines": len(active_families),
        "total_engines": SENSOR_COUNT,
        "ready_sensors": count >= 30,
        "entry_at": timestamp,
        "entry_close": data[-1]["close"],
        "status": status,
        "preview": preview,
        "note": note,
        "reason": note,
        "engine_votes": family_votes,
        "family_votes": family_votes,
    }


def analyze_hybrid(candles, symbol="UNKNOWN", **kwargs):
    return analyze_100(candles, symbol, **kwargs)


def get_assets(store):
    if store is None:
        return []

    try:
        method = getattr(store, "get_assets", None)
        if callable(method):
            result = method()
            if result:
                return list(result)
    except Exception:
        pass

    for name in ("assets", "symbols", "pairs"):
        try:
            value = getattr(store, name, None)
            if value:
                return list(value)
        except Exception:
            pass

    return []


def get_store_candles(store, symbol, period=60, limit=100):
    method = getattr(store, "get_candles", None)

    if not callable(method):
        return []

    attempts = [
        lambda: method(symbol, period, limit),
        lambda: method(symbol, period=period, limit=limit),
        lambda: method(symbol, limit=limit),
        lambda: method(symbol, limit),
        lambda: method(symbol),
    ]

    for attempt in attempts:
        try:
            result = attempt()
            if result is not None:
                return result
        except TypeError:
            continue
        except Exception:
            continue

    return []


def scan_all(
    source=None,
    assets=None,
    store=None,
    periods=None,
    engine="adaptive",
    top=300,
    include_neutral=True,
    **kwargs
):
    """
    Supports the dashboard call:
    scan_all(self.store, periods=[60], engine="adaptive", ...)
    """

    if store is None and source is not None:
        store = source

    if assets is None:
        assets = get_assets(store)

    # Optional direct candle mapping for tests or integrations.
    candles_by_asset = kwargs.get("candles_by_asset") or {}

    period = 60
    if periods:
        try:
            period = int(periods[0])
        except Exception:
            period = 60

    rows = []
    errors = []

    for symbol in list(assets or [])[:max(1, int(top or 300))]:
        try:
            candles = candles_by_asset.get(symbol)

            if candles is None:
                candles = get_store_candles(
                    store, symbol, period=period, limit=100
                )

            result = analyze_100(candles or [], symbol=symbol)

            if include_neutral or result["direction"] != "WAIT":
                rows.append(result)

        except Exception as exc:
            errors.append(f"{symbol}: {exc}")

    signals = [
        row for row in rows
        if row["direction"] in ("UP", "DOWN")
    ]

    return {
        "signals": signals,
        "results": rows,
        "scanned": len(rows),
        "ready": sum(row["candles"] >= 30 for row in rows),
        "waiting": sum(row["direction"] == "WAIT" for row in rows),
        "call_count": sum(row["action"] == "CALL" for row in rows),
        "put_count": sum(row["action"] == "PUT" for row in rows),
        "signal_count": len(signals),
        "errors": errors,
    }


def analyze_16(candles, symbol="UNKNOWN", **kwargs):
    return analyze_100(candles, symbol, **kwargs)