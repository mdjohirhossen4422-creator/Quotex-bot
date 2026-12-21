#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import time
from statistics import mean

MIN_CANDLES = 8
PERIOD = 60


def ema(values, period):
    alpha = 2.0 / (period + 1)
    result = [float(values[0])]

    for value in values[1:]:
        result.append(
            alpha * float(value)
            + (1 - alpha) * result[-1]
        )

    return result


def calculate_rsi(closes, period=7):
    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [max(x, 0) for x in changes[-period:]]
    losses = [max(-x, 0) for x in changes[-period:]]

    avg_gain = mean(gains)
    avg_loss = mean(losses)

    if avg_loss == 0:
        return 100.0 if avg_gain else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def empty_result(count, reason):
    return {
        "signal": "WAIT",
        "confidence": 0,
        "candles": count,
        "scanner_votes": 0,
        "confirmation_votes": 0,
        "scanner_up": 0,
        "scanner_down": 0,
        "confirmation_up": 0,
        "confirmation_down": 0,
        "rsi": 50,
        "reasons": [reason]
    }


def analyze_pair(pair, store):
    candles = store.get_candles(
        pair,
        PERIOD,
        100,
        completed_only=True
    )

    now_minute = int(time.time() // PERIOD) * PERIOD

    # Only fully completed candles.
    candles = [
        c for c in candles
        if int(c[0]) + PERIOD <= now_minute
    ]

    candles = candles[-MIN_CANDLES:]
    count = len(candles)

    if count < MIN_CANDLES:
        return empty_result(
            count,
            "Waiting for 8 completed M1 candles"
        )

    times = [int(c[0]) for c in candles]

    if now_minute - (times[-1] + PERIOD) > 120:
        return empty_result(
            count,
            "Feed is stale; waiting for fresh ticks"
        )

    if any(
        times[i] - times[i - 1] != PERIOD
        for i in range(1, len(times))
    ):
        return empty_result(
            count,
            "Candle gap detected; waiting for continuous data"
        )

    opens = [float(c[1]) for c in candles]
    highs = [float(c[2]) for c in candles]
    lows = [float(c[3]) for c in candles]
    closes = [float(c[4]) for c in candles]

    for o, h, l, c in zip(opens, highs, lows, closes):
        if not (
            l <= min(o, c)
            and max(o, c) <= h
            and h >= l
        ):
            return empty_result(count, "Invalid OHLC data")

    fast = ema(closes, 3)[-1]
    slow = ema(closes, 5)[-1]
    rsi = calculate_rsi(closes, 7)

    last = closes[-1]
    previous = closes[-2]
    body = closes[-1] - opens[-1]

    candle_range = max(highs[-1] - lows[-1], 1e-12)
    close_position = (last - lows[-1]) / candle_range

    # 30 scanner votes.
    scanner_up = 0
    scanner_down = 0

    for i in range(30):
        family = i % 6
        vote = 0

        if family == 0:
            vote = 1 if fast > slow else -1 if fast < slow else 0

        elif family == 1:
            lookback = 2 + (i % 3)
            move = last - closes[-lookback]
            vote = 1 if move > 0 else -1 if move < 0 else 0

        elif family == 2:
            vote = 1 if body > 0 else -1 if body < 0 else 0

        elif family == 3:
            vote = (
                1 if rsi > 50 + (i % 5)
                else -1 if rsi < 50 - (i % 5)
                else 0
            )

        elif family == 4:
            avg = mean(closes[-(3 + (i % 3)):])
            vote = 1 if last > avg else -1 if last < avg else 0

        else:
            vote = (
                1 if close_position > 0.55
                else -1 if close_position < 0.45
                else 0
            )

        if vote > 0:
            scanner_up += 1
        elif vote < 0:
            scanner_down += 1

    # 70 confirmation votes.
    confirmation_up = 0
    confirmation_down = 0

    for i in range(70):
        family = i % 7
        vote = 0

        if family == 0:
            vote = 1 if fast > slow else -1 if fast < slow else 0

        elif family == 1:
            lookback = 2 + (i % 4)
            move = last - closes[-lookback]
            vote = 1 if move > 0 else -1 if move < 0 else 0

        elif family == 2:
            vote = (
                1 if rsi > 50 + (i % 8)
                else -1 if rsi < 50 - (i % 8)
                else 0
            )

        elif family == 3:
            vote = 1 if body > 0 else -1 if body < 0 else 0

        elif family == 4:
            vote = (
                1 if last > previous
                else -1 if last < previous
                else 0
            )

        elif family == 5:
            avg = mean(closes[-(4 + (i % 4)):])
            vote = 1 if last > avg else -1 if last < avg else 0

        else:
            if fast > slow and rsi < 75:
                vote = 1
            elif fast < slow and rsi > 25:
                vote = -1

        if vote > 0:
            confirmation_up += 1
        elif vote < 0:
            confirmation_down += 1

    scanner_total = scanner_up + scanner_down
    confirmation_total = (
        confirmation_up + confirmation_down
    )

    up_ratio = (
        scanner_up / scanner_total
        + confirmation_up / confirmation_total
    ) / 2 if scanner_total and confirmation_total else 0

    down_ratio = (
        scanner_down / scanner_total
        + confirmation_down / confirmation_total
    ) / 2 if scanner_total and confirmation_total else 0

    confidence = round(max(up_ratio, down_ratio) * 100)

    signal = "WAIT"

    if (
        scanner_up >= 18
        and confirmation_up >= 42
        and up_ratio >= 0.68
        and up_ratio - down_ratio >= 0.20
    ):
        signal = "UP"

    elif (
        scanner_down >= 18
        and confirmation_down >= 42
        and down_ratio >= 0.68
        and down_ratio - up_ratio >= 0.20
    ):
        signal = "DOWN"

    reasons = [
        "Scanner UP/DOWN: %s/%s" % (
            scanner_up, scanner_down
        ),
        "Confirmation UP/DOWN: %s/%s" % (
            confirmation_up, confirmation_down
        ),
        "RSI: %.2f" % rsi,
        "Vote agreement: %s%%; not win probability" % confidence
    ]

    if signal == "WAIT":
        reasons.append("Required confirmation not reached")

    return {
        "signal": signal,
        "confidence": confidence,
        "candles": count,
        "scanner_votes": scanner_total,
        "confirmation_votes": confirmation_total,
        "scanner_up": scanner_up,
        "scanner_down": scanner_down,
        "confirmation_up": confirmation_up,
        "confirmation_down": confirmation_down,
        "rsi": round(rsi, 2),
        "reasons": reasons,
        "last_candle_time": times[-1],
        "target_candle_time": times[-1] + PERIOD
    }