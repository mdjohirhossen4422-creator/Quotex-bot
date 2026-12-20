#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from statistics import mean


MIN_CANDLES = 8


def ema(values, period):

    if not values:
        return []

    alpha = 2.0 / (period + 1)
    result = [float(values[0])]

    for value in values[1:]:
        result.append(
            alpha * float(value)
            + (1 - alpha) * result[-1]
        )

    return result


def calculate_rsi(closes, period=7):

    if len(closes) < period + 1:
        return 50.0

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


def analyze_pair(pair, store):

    candles = store.get_candles(
        pair,
        60,
        120,
        completed_only=True
    )

    count = len(candles)

    if count < MIN_CANDLES:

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
            "reasons": [
                "Need 8 completed candles; have %s" % count
            ]
        }

    opens = [float(x[1]) for x in candles]
    highs = [float(x[2]) for x in candles]
    lows = [float(x[3]) for x in candles]
    closes = [float(x[4]) for x in candles]

    last = closes[-1]
    previous = closes[-2]

    rsi = calculate_rsi(closes, 7)

    fast_ema = ema(closes, 3)
    slow_ema = ema(closes, 5)

    trend_up = fast_ema[-1] > slow_ema[-1]
    trend_down = fast_ema[-1] < slow_ema[-1]

    momentum = last - closes[-4]
    body = closes[-1] - opens[-1]

    candle_range = max(
        highs[-1] - lows[-1],
        0.000000001
    )

    # 30 scanner sensors
    scanner_up = 0
    scanner_down = 0

    for i in range(30):

        family = i % 6
        vote = 0

        if family == 0:
            vote = 1 if trend_up else -1 if trend_down else 0

        elif family == 1:
            vote = 1 if momentum > 0 else -1 if momentum < 0 else 0

        elif family == 2:
            vote = 1 if body > 0 else -1 if body < 0 else 0

        elif family == 3:
            vote = 1 if rsi > 52 else -1 if rsi < 48 else 0

        elif family == 4:
            avg = mean(closes[-5:])
            vote = 1 if last > avg else -1 if last < avg else 0

        else:
            position = (
                (last - lows[-1]) / candle_range
            )

            vote = (
                1 if position > 0.60
                else -1 if position < 0.40
                else 0
            )

        if vote > 0:
            scanner_up += 1

        elif vote < 0:
            scanner_down += 1

    # 70 confirmation sensors
    confirmation_up = 0
    confirmation_down = 0

    for i in range(70):

        family = i % 7
        vote = 0

        if family == 0:
            vote = 1 if trend_up else -1 if trend_down else 0

        elif family == 1:
            vote = 1 if momentum > 0 else -1 if momentum < 0 else 0

        elif family == 2:
            vote = 1 if rsi >= 50 else -1

        elif family == 3:
            vote = 1 if body > 0 else -1 if body < 0 else 0

        elif family == 4:
            vote = 1 if last > previous else -1 if last < previous else 0

        elif family == 5:
            avg = mean(closes[-8:])
            vote = 1 if last > avg else -1 if last < avg else 0

        else:
            vote = (
                1 if trend_up and rsi < 70
                else -1 if trend_down and rsi > 30
                else 0
            )

        if vote > 0:
            confirmation_up += 1

        elif vote < 0:
            confirmation_down += 1

    su = scanner_up
    sd = scanner_down
    cu = confirmation_up
    cd = confirmation_down

    scanner_total = max(su + sd, 1)
    confirmation_total = max(cu + cd, 1)

    up_ratio = (
        su / scanner_total
        + cu / confirmation_total
    ) / 2

    down_ratio = (
        sd / scanner_total
        + cd / confirmation_total
    ) / 2

    confidence = round(
        max(up_ratio, down_ratio) * 100
    )

    signal = "WAIT"

    reasons = [
        "Scanner UP/DOWN: %s/%s" % (su, sd),
        "Confirmation UP/DOWN: %s/%s" % (cu, cd),
        "RSI: %.2f" % rsi
    ]

    if (
        su >= 18
        and cu >= 42
        and up_ratio >= 0.62
    ):

        signal = "UP"

    elif (
        sd >= 18
        and cd >= 42
        and down_ratio >= 0.62
    ):

        signal = "DOWN"

    else:

        reasons.append(
            "Votes are not strong enough"
        )

    return {
        "signal": signal,
        "confidence": confidence,
        "candles": count,
        "scanner_votes": su + sd,
        "confirmation_votes": cu + cd,
        "scanner_up": su,
        "scanner_down": sd,
        "confirmation_up": cu,
        "confirmation_down": cd,
        "rsi": round(rsi, 2),
        "reasons": reasons
    }