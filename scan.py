"""
QUOTEX OTC — ADAPTIVE 100 SENSOR SCANNER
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


def _number(value, default=0.0):
    try:
        result = float(value)
        return result if math.isfinite(result) else default
    except (TypeError, ValueError):
        return default


def _price(candle, key, fallback=0.0):
    if isinstance(candle, dict):
        return _number(candle.get(key, fallback), fallback)
    return fallback


def _normalize(candles):
    result = []
    for candle in candles or []:
        if not isinstance(candle, dict):
            continue

        close = _price(candle, "close")
        if close <= 0:
            continue

        result.append({
            "open": _price(candle, "open", close),
            "high": _price(candle, "high", close),
            "low": _price(candle, "low", close),
            "close": close,
            "volume": _price(candle, "volume", 0),
        })

    return result


def _ema(values, period):
    if not values:
        return 0.0

    alpha = 2.0 / (period + 1)
    result = values[0]

    for value in values[1:]:
        result = alpha * value + (1 - alpha) * result

    return result


def _rsi(values, period=14):
    if len(values) <= period:
        return 50.0

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period

    if avg_loss == 0:
        return 100.0 if avg_gain else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def _sensor_votes(candles):
    closes = [c["close"] for c in candles]
    last = candles[-1]
    previous = candles[-2]

    votes = defaultdict(list)

    # 10 families × 10 parameter variations = 100 sensors.
    for period in range(3, 13):
        fast = _ema(closes[-max(period * 3, 10):], period)
        slow = _ema(closes[-max(period * 5, 15):], period + 5)

        votes["trend"].append(
            1 if fast > slow else -1 if fast < slow else 0
        )

    for period in range(3, 13):
        momentum = closes[-1] - closes[-min(len(closes), period + 1)]
        votes["momentum"].append(
            1 if momentum > 0 else -1 if momentum < 0 else 0
        )

    for period in range(5, 15):
        value = _rsi(closes, period)
        votes["rsi"].append(
            1 if 50 < value < 72 else
            -1 if 28 < value < 50 else 0
        )

    for period in range(3, 13):
        fast = _ema(closes[-40:], period)
        slow = _ema(closes[-40:], period + 8)
        votes["macd"].append(
            1 if fast > slow else -1 if fast < slow else 0
        )

    for period in range(5, 15):
        window = candles[-period-1:-1]
        if not window:
            votes["breakout"].append(0)
            continue

        highest = max(c["high"] for c in window)
        lowest = min(c["low"] for c in window)

        votes["breakout"].append(
            1 if last["close"] > highest else
            -1 if last["close"] < lowest else 0
        )

    for period in range(3, 13):
        body = last["close"] - last["open"]
        votes["candle"].append(
            1 if body > 0 else -1 if body < 0 else 0
        )

    for period in range(3, 13):
        recent = candles[-period:]
        high = max(c["high"] for c in recent)
        low = min(c["low"] for c in recent)
        midpoint = (high + low) / 2

        votes["structure"].append(
            1 if last["close"] > midpoint else
            -1 if last["close"] < midpoint else 0
        )

    for period in range(3, 13):
        recent = candles[-period:]
        ranges = [max(c["high"] - c["low"], 0) for c in recent]
        average = sum(ranges) / len(ranges) if ranges else 0
        current = max(last["high"] - last["low"], 0)

        votes["volatility"].append(
            1 if current > average * 1.2 and
            last["close"] > last["open"] else
            -1 if current > average * 1.2 and
            last["close"] < last["open"] else 0
        )

    for period in range(3, 13):
        average = sum(closes[-period:]) / period
        votes["mean_reversion"].append(
            -1 if last["close"] > average * 1.003 else
            1 if last["close"] < average * 0.997 else 0
        )

    for period in range(3, 13):
        movement = last["close"] - previous["close"]
        votes["tick_pressure"].append(
            1 if movement > 0 else -1 if movement < 0 else 0
        )

    return votes


def analyze_100(candles, symbol="UNKNOWN", allow_preview=True):
    data = _normalize(candles)

    count = len(data)

    if count < 8:
        return {
            "symbol": symbol,
            "direction": "WAIT",
            "action": "NEUTRAL",
            "signal": "NEUTRAL",
            "confidence": 0,
            "agreement": 0,
            "candles": count,
            "ready_sensors": False,
            "status": "WAIT",
            "note": f"WAIT — {count}/8 CANDLES",
            "family_votes": {},
        }

    votes = _sensor_votes(data)

    family_votes = {}
    all_votes = []

    for family in FAMILIES:
        values = votes.get(family, [])
        positive = sum(v == 1 for v in values)
        negative = sum(v == -1 for v in values)

        direction = 1 if positive > negative else (
            -1 if negative > positive else 0
        )

        family_votes[family] = {
            "direction": "UP" if direction == 1 else (
                "DOWN" if direction == -1 else "NEUTRAL"
            ),
            "up": positive,
            "down": negative,
            "total": len(values),
        }

        all_votes.extend(values)

    up = sum(v == 1 for v in all_votes)
    down = sum(v == -1 for v in all_votes)
    active = up + down

    if not active:
        direction = "WAIT"
        agreement = 0
        confidence = 0
    else:
        direction = "UP" if up > down else (
            "DOWN" if down > up else "WAIT"
        )

        agreement = round(
            100 * max(up, down) / active
        ) if direction != "WAIT" else 0

        confidence = round(
            50 + abs(up - down) / max(active, 1) * 50
        ) if direction != "WAIT" else 0

    preview = count < 30

    family_active = [
        item for item in family_votes.values()
        if item["direction"] != "NEUTRAL"
    ]

    family_agreement = (
        sum(item["direction"] == direction for item in family_active)
        / len(family_active) * 100
        if family_active and direction != "WAIT" else 0
    )

    # Avoid displaying weak or contradictory directions.
    if (
        direction == "WAIT"
        or agreement < 60
        or family_agreement < 50
        or len(family_active) < 4
    ):
        direction = "WAIT"

    action = (
        "CALL" if direction == "UP" else
        "PUT" if direction == "DOWN" else
        "NEUTRAL"
    )

    status = (
        "PREVIEW" if preview and direction != "WAIT" else
        "CONFIRMED" if not preview and direction != "WAIT" else
        "WAIT"
    )

    return {
        "symbol": symbol,
        "direction": direction,
        "signal": action,
        "action": action,
        "confidence": confidence if direction != "WAIT" else 0,
        "agreement": agreement if direction != "WAIT" else 0,
        "family_agreement": round(family_agreement),
        "family_votes": family_votes,
        "candles": count,
        "ready_sensors": count >= 30,
        "status": status,
        "preview": preview,
        "sensor_count": SENSOR_COUNT,
        "note": (
            f"{status} — {count} CANDLES"
            if direction != "WAIT"
            else f"WAIT — WEAK OR MIXED SETUP ({count} CANDLES)"
        ),
    }


def analyze_hybrid(candles, symbol="UNKNOWN", **kwargs):
    return analyze_100(
        candles,
        symbol=symbol,
        allow_preview=kwargs.get("allow_preview", True),
    )


def scan_all(feed=None, assets=None, store=None, **kwargs):
    """
    Compatibility scanner.
    Supply candles_by_asset={symbol: candles} or a feed/store
    exposing get_candles(symbol, limit).
    """
    candles_by_asset = kwargs.get("candles_by_asset") or {}
    if assets is None:
        assets = list(candles_by_asset.keys())

    rows = []
    errors = []

    for symbol in assets or []:
        try:
            candles = candles_by_asset.get(symbol)

            if candles is None and feed is not None:
                candles = feed.get_candles(symbol, limit=100)

            if candles is None and store is not None:
                candles = store.get_candles(symbol, limit=100)

            result = analyze_100(
                candles or [],
                symbol=symbol,
                allow_preview=True,
            )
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
    return analyze_100(candles, symbol=symbol, **kwargs)