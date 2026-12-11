#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX OTC — 100 SENSOR ADAPTIVE SCANNER
Signal-only. No auto trading.
"""

import math
import time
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
                ts = row.get("timestamp", row.get("time", row.get("at")))

            elif isinstance(row, (list, tuple)) and len(row) >= 5:
                ts = row[0]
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
                "timestamp": ts,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
            })
        except Exception:
            continue

    result.sort(
        key=lambda x: number(x["timestamp"], 0)
    )
    return result


def remove_forming_candle(candles, period=60):
    """
    Market feed may append the currently forming candle.
    Exclude it when its timestamp identifies the current period.
    """
    if not candles:
        return candles

    last = candles[-1]
    ts = number(last.get("timestamp"), 0)

    if ts > 100000000000:
        ts /= 1000

    if ts > 0:
        bucket = int(ts // period) * period
        now_bucket = int(time.time() // period) * period

        if bucket >= now_bucket:
            return candles[:-1]

    return candles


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

    recent = changes[-period:]
    gain = sum(max(x, 0) for x in recent) / period
    loss = sum(max(-x, 0) for x in recent) / period

    if loss == 0:
        return 100.0 if gain else 50.0

    return 100 - (100 / (1 + gain / loss))


def sensor_analysis(candles):
    closes = [x["close"] for x in candles]
    last = candles[-1]
    previous = candles[-2]

    votes = defaultdict(list)
    body = last["close"] - last["open"]

    # 10 families × 10 parameter variations = 100 tests.

    for p in range(3, 13):
        fast = ema(closes[-40:], p)
        slow = ema(closes[-40:], p + 5)
        votes["trend"].append(
            1 if fast > slow else -1 if fast < slow else 0
        )

    for p in range(3, 13):
        old = closes[-min(len(closes), p + 1)]
        change = closes[-1] - old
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
            1 if movement > 0 else -1 if movement < 0 else 0
        )

    return votes


def wait_result(symbol, count, reason):
    return {
        "asset": symbol,
        "symbol": symbol,
        "direction": "WAIT",
        "action": "NEUTRAL",
        "signal": "NEUTRAL",
        "confidence": 0,
        "agreement": 0,
        "family_agreement": 0,
        "candles": count,
        "ready_engines": 0,
        "total_engines": SENSOR_COUNT,
        "ready_sensors": 0,
        "entry_at": None,
        "entry_close": None,
        "status": "WAIT",
        "preview": False,
        "note": reason,
        "reason": reason,
        "engine_votes": {},
        "family_votes": {},
    }


def analyze_100(candles, symbol="UNKNOWN", allow_preview=True):
    data = normalize_candles(candles)
    count = len(data)

    if count < 8:
        return wait_result(
            symbol, count, f"WAIT — NEED 8 CLOSED CANDLES ({count}/8)"
        )

    votes = sensor_analysis(data)
    family_votes = {}
    family_directions = []

    for family in FAMILIES:
        values = votes[family]
        up = sum(x == 1 for x in values)
        down = sum(x == -1 for x in values)
        active = up + down

        direction = (
            "UP" if up > down else
            "DOWN" if down > up else "WAIT"
        )

        family_votes[family] = {
            "direction": direction,
            "up": up,
            "down": down,
            "total": len(values),
            "active": active,
        }

        if direction != "WAIT" and active:
            family_directions.append(direction)

    active_families = len(family_directions)

    if not active_families:
        return wait_result(
            symbol, count, "WAIT — NO CLEAR FAMILY AGREEMENT"
        )

    up_families = family_directions.count("UP")
    down_families = family_directions.count("DOWN")

    direction = "UP" if up_families > down_families else (
        "DOWN" if down_families > up_families else "WAIT"
    )

    if direction == "WAIT":
        return wait_result(
            symbol, count, "WAIT — MIXED FAMILY VOTES"
        )

    agreement = round(
        max(up_families, down_families) * 100 / active_families
    )

    # Sensor agreement within each family is shown separately.
    matching = [
        family_votes[f]["up" if direction == "UP" else "down"]
        for f in FAMILIES
    ]
    active_sensor_votes = sum(
        family_votes[f]["active"] for f in FAMILIES
    )
    matching_sensor_votes = sum(matching)

    sensor_agreement = round(
        matching_sensor_votes * 100 / active_sensor_votes
    ) if active_sensor_votes else 0

    confidence = round(
        (agreement * 0.7) + (sensor_agreement * 0.3)
    )

    if active_families < 4 or agreement < 60:
        return wait_result(
            symbol, count, "WAIT — WEAK OR MIXED SETUP"
        )

    preview = count < 30

    if preview and not allow_preview:
        return wait_result(
            symbol, count, "WAIT — NEED 30 CLOSED CANDLES"
        )

    status = "PREVIEW" if preview else "CONFIRMED"
    action = "CALL" if direction == "UP" else "PUT"

    return {
        "asset": symbol,
        "symbol": symbol,
        "direction": direction,
        "action": action,
        "signal": action,
        "confidence": confidence,
        "agreement": agreement,
        "family_agreement": agreement,
        "sensor_agreement": sensor_agreement,
        "candles": count,
        "ready_engines": active_families,
        "total_engines": SENSOR_COUNT,
        "ready_sensors": sum(
            family_votes[f]["active"] for f in FAMILIES
        ),
        "entry_at": data[-1]["timestamp"],
        "entry_close": data[-1]["close"],
        "status": status,
        "preview": preview,
        "note": f"{status} — {count} CLOSED M1 CANDLES",
        "reason": f"{status} — {count} CLOSED M1 CANDLES",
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
                return sorted(set(str(x) for x in result if x))
    except Exception:
        pass

    for name in ("assets", "symbols", "pairs"):
        try:
            value = getattr(store, name, None)
            if value:
                return sorted(set(str(x) for x in value if x))
        except Exception:
            pass

    return []


def get_store_candles(store, symbol, period=60, limit=100):
    method = getattr(store, "get_candles", None)

    if not callable(method):
        return []

    try:
        return method(symbol, period=period, limit=limit) or []
    except TypeError:
        try:
            return method(symbol, period, limit) or []
        except Exception:
            return []
    except Exception:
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
    if store is None:
        store = source

    if assets is None:
        assets = get_assets(store)

    period = 60
    if periods:
        try:
            period = int(periods[0])
        except Exception:
            pass

    candle_map = kwargs.get("candles_by_asset") or {}
    rows = []
    errors = []

    for symbol in list(assets or [])[:max(1, int(top or 300))]:
        try:
            candles = candle_map.get(symbol)

            if candles is None:
                candles = get_store_candles(
                    store, symbol, period, 150
                )

            candles = normalize_candles(candles)
            candles = remove_forming_candle(candles, period)

            result = analyze_100(candles, symbol)

            if include_neutral or result["direction"] != "WAIT":
                rows.append(result)

        except Exception as exc:
            errors.append(f"{symbol}: {exc}")

    signals = [
        x for x in rows
        if x["direction"] in ("UP", "DOWN")
    ]

    return {
        "signals": signals,
        "results": rows,
        "scanned": len(rows),
        "ready": sum(x["candles"] >= 30 for x in rows),
        "waiting": sum(x["direction"] == "WAIT" for x in rows),
        "call_count": sum(x["action"] == "CALL" for x in rows),
        "put_count": sum(x["action"] == "PUT" for x in rows),
        "signal_count": len(signals),
        "errors": errors,
    }


def analyze_16(candles, symbol="UNKNOWN", **kwargs):
    return analyze_100(candles, symbol, **kwargs)