#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - 30 SCANNER + 70 CONFIRMATION
M1 OTC technical analysis.
Signal only. No automatic trading.
"""

from statistics import mean


def ema(values, period):
    if not values:
        return 0.0

    alpha = 2.0 / (period + 1)
    value = float(values[0])

    for item in values[1:]:
        value += alpha * (float(item) - value)

    return value


def calculate_rsi(values, period=14):
    if len(values) <= period:
        return 50.0

    changes = [
        values[i] - values[i - 1]
        for i in range(len(values) - period, len(values))
    ]

    gains = sum(max(x, 0) for x in changes) / period
    losses = sum(max(-x, 0) for x in changes) / period

    if losses == 0:
        return 100.0 if gains > 0 else 50.0

    rs = gains / losses
    return 100.0 - (100.0 / (1.0 + rs))


def normalize_candle(candle):
    try:
        if isinstance(candle, dict):
            return (
                int(candle.get("timestamp", candle.get("time", 0))),
                float(candle["open"]),
                float(candle["high"]),
                float(candle["low"]),
                float(candle["close"]),
                float(candle.get("volume", 0)),
            )

        return (
            int(candle[0]),
            float(candle[1]),
            float(candle[2]),
            float(candle[3]),
            float(candle[4]),
            float(candle[5] or 0),
        )

    except (ValueError, TypeError, KeyError, IndexError):
        return None


def analyze_pair(candles):
    candles = [
        normalize_candle(c)
        for c in (candles or [])
    ]

    candles = [
        c for c in candles
        if c is not None and c[4] > 0
    ]

    candles.sort(key=lambda x: x[0])

    result = {
        "direction": "WAIT",
        "status": "WAIT",
        "confidence": 0,
        "rsi": 50,
        "agreement": 0,
        "scanner_votes": {"UP": 0, "DOWN": 0},
        "confirmation_votes": {"UP": 0, "DOWN": 0},
        "reason": "Waiting for completed candles",
        "candles": len(candles),
    }

    if len(candles) < 20:
        result["reason"] = (
            f"Need 20 candles; available {len(candles)}"
        )
        return result

    opens = [c[1] for c in candles]
    highs = [c[2] for c in candles]
    lows = [c[3] for c in candles]
    closes = [c[4] for c in candles]

    price = closes[-1]
    previous_price = closes[-2]

    rsi = calculate_rsi(closes)
    ema5 = ema(closes[-40:], 5)
    ema9 = ema(closes[-50:], 9)
    ema20 = ema(closes[-60:], 20)

    momentum = closes[-1] - closes[-4]
    old_momentum = closes[-4] - closes[-7]

    last_open = opens[-1]
    last_high = highs[-1]
    last_low = lows[-1]
    last_close = closes[-1]

    candle_range = max(last_high - last_low, 1e-12)
    candle_body = last_close - last_open
    close_position = (last_close - last_low) / candle_range

    recent_high = max(highs[-11:-1])
    recent_low = min(lows[-11:-1])

    # 30 scanner checks
    scanner = []

    checks = [
        ema5 > ema9,
        ema9 > ema20,
        price > ema20,
        momentum > 0,
        old_momentum > 0,
        candle_body > 0,
        close_position > 0.60,
        price > recent_high,
        closes[-1] > closes[-2],
        closes[-1] > closes[-3],
        closes[-1] > closes[-5],
        ema5 > ema20,
        ema9 > ema(closes[-50:], 15),
        closes[-2] > closes[-3],
        closes[-3] > closes[-4],
    ]

    for check in checks:
        scanner.append("UP" if check else "DOWN")

    for period in (3, 5, 7, 9, 12, 15, 18, 20, 24, 30):
        average = ema(closes[-max(period * 2, 40):], period)
        scanner.append("UP" if price > average else "DOWN")

    # Keep exactly 30 scanner votes
    scanner = scanner[:30]

    # 70 confirmation checks
    confirmation = []

    for period in range(5, 75):
        average = ema(closes[-min(len(closes), period * 2):], period)
        confirmation.append(
            "UP" if price > average else "DOWN"
        )

    confirmation = confirmation[:70]

    scanner_up = scanner.count("UP")
    scanner_down = scanner.count("DOWN")

    confirm_up = confirmation.count("UP")
    confirm_down = confirmation.count("DOWN")

    scanner_direction = (
        "UP" if scanner_up > scanner_down else
        "DOWN" if scanner_down > scanner_up else "WAIT"
    )

    confirmation_direction = (
        "UP" if confirm_up > confirm_down else
        "DOWN" if confirm_down > confirm_up else "WAIT"
    )

    total_up = scanner_up + confirm_up
    total_down = scanner_down + confirm_down
    total = total_up + total_down

    confidence = round(
        max(total_up, total_down) / max(total, 1) * 100,
        1
    )

    agreement = round(
        min(scanner_up, scanner_down) * 0
        + min(confirm_up, confirm_down) * 0
        + (
            min(
                scanner_up / 30,
                confirm_up / 70
            ) if total_up > total_down else
            min(
                scanner_down / 30,
                confirm_down / 70
            )
        ),
        2
    )

    # Avoid signals in overextended RSI conditions.
    rsi_ok_up = rsi < 72
    rsi_ok_down = rsi > 28

    direction = "WAIT"
    reason = "Scanner and confirmation disagree"

    if (
        scanner_direction == "UP"
        and confirmation_direction == "UP"
        and confidence >= 60
        and rsi_ok_up
    ):
        direction = "UP"
        reason = "Scanner and confirmation support UP"

    elif (
        scanner_direction == "DOWN"
        and confirmation_direction == "DOWN"
        and confidence >= 60
        and rsi_ok_down
    ):
        direction = "DOWN"
        reason = "Scanner and confirmation support DOWN"

    elif rsi >= 72:
        reason = "RSI high; waiting for a safer setup"

    elif rsi <= 28:
        reason = "RSI low; waiting for a safer setup"

    result.update({
        "direction": direction,
        "status": "CONFIRMED" if direction != "WAIT" else "WAIT",
        "confidence": confidence,
        "rsi": round(rsi, 2),
        "agreement": agreement,
        "scanner_votes": {
            "UP": scanner_up,
            "DOWN": scanner_down,
        },
        "confirmation_votes": {
            "UP": confirm_up,
            "DOWN": confirm_down,
        },
        "reason": reason,
        "candles": len(candles),
        "price": price,
    })

    return result