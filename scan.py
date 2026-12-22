#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""QX Quant M1 technical consensus scanner."""

import time
from math import isfinite

MIN_CANDLES = 60
MAX_CANDLES = 120
MIN_ADX = 15
MIN_VOTES = 4


def ema(values, period):
    if len(values) < period:
        return None

    value = sum(values[:period]) / period
    alpha = 2.0 / (period + 1)

    for price in values[period:]:
        value = price * alpha + value * (1 - alpha)

    return value


def rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]
    gain = sum(max(x, 0) for x in recent) / period
    loss = sum(max(-x, 0) for x in recent) / period

    if loss == 0:
        return 100.0

    rs = gain / loss
    return 100 - (100 / (1 + rs))


def macd(values):
    if len(values) < 35:
        return None, None

    line = []

    for i in range(26, len(values) + 1):
        part = values[:i]
        fast = ema(part, 12)
        slow = ema(part, 26)

        if fast is None or slow is None:
            continue

        line.append(fast - slow)

    if len(line) < 9:
        return None, None

    return line[-1], ema(line, 9)


def adx(rows, period=14):
    if len(rows) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    trs = []

    for i in range(1, len(rows)):
        previous = rows[i - 1]
        current = rows[i]

        up_move = current[2] - previous[2]
        down_move = previous[3] - current[3]

        plus_dm.append(
            up_move if up_move > down_move and up_move > 0 else 0
        )
        minus_dm.append(
            down_move if down_move > up_move and down_move > 0 else 0
        )

        trs.append(max(
            current[2] - current[3],
            abs(current[2] - previous[4]),
            abs(current[3] - previous[4])
        ))

    dx_values = []

    for i in range(period - 1, len(trs)):
        start = i - period + 1
        tr_sum = sum(trs[start:i + 1])

        if tr_sum <= 0:
            continue

        plus_di = 100 * sum(plus_dm[start:i + 1]) / tr_sum
        minus_di = 100 * sum(minus_dm[start:i + 1]) / tr_sum

        denominator = plus_di + minus_di
        if denominator:
            dx_values.append(
                100 * abs(plus_di - minus_di) / denominator
            )

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


def wait(reason, count=0, **extra):
    result = {
        "signal": "WAIT",
        "status": "WAIT",
        "confidence": 0,
        "candles": count,
        "reason": reason,
        "note": reason
    }
    result.update(extra)
    return result


def normalize_rows(rows):
    clean = []

    for row in rows:
        try:
            if isinstance(row, dict):
                ts = row.get("timestamp", row.get("time", row.get("ts")))
                op = row.get("open", row.get("o"))
                high = row.get("high", row.get("h"))
                low = row.get("low", row.get("l"))
                close = row.get("close", row.get("c"))
            else:
                ts, op, high, low, close = row[:5]

            ts = float(ts)
            if ts > 10_000_000_000:
                ts /= 1000

            op, high, low, close = map(
                float, (op, high, low, close)
            )

            if not all(isfinite(x) for x in (
                ts, op, high, low, close
            )):
                continue

            if min(op, high, low, close) <= 0:
                continue

            if high < max(op, low, close):
                continue

            if low > min(op, high, close):
                continue

            clean.append([ts, op, high, low, close])

        except (TypeError, ValueError, IndexError):
            continue

    clean.sort(key=lambda x: x[0])

    # Remove duplicate timestamps; keep the last row.
    unique = {}
    for row in clean:
        unique[int(row[0])] = row

    return list(unique.values())


def analyze(rows):
    if not isinstance(rows, (list, tuple)):
        return wait("Invalid candle data")

    clean = normalize_rows(rows)

    # Do not use the still-forming current M1 candle.
    current_bucket = int(time.time() // 60) * 60
    clean = [
        row for row in clean
        if int(row[0] // 60) * 60 < current_bucket
    ]

    clean = clean[-MAX_CANDLES:]

    if len(clean) < MIN_CANDLES:
        return wait(
            "Waiting for 60 completed M1 candles",
            len(clean)
        )

    closes = [row[4] for row in clean]

    e9 = ema(closes, 9)
    e21 = ema(closes, 21)
    e50 = ema(closes, 50)
    r = rsi(closes)
    a = adx(clean)
    macd_line, signal_line = macd(closes)

    indicators = (e9, e21, e50, r, a, macd_line, signal_line)

    if any(value is None for value in indicators):
        return wait("Indicator data incomplete", len(clean))

    if a < MIN_ADX:
        return wait(
            "Weak trend: ADX below filter",
            len(clean),
            adx=round(a, 2),
            rsi=round(r, 2)
        )

    votes = []

    # EMA trend
    if e9 > e21 > e50:
        votes.append(1)
    elif e9 < e21 < e50:
        votes.append(-1)
    else:
        votes.append(0)

    # Price relative to EMA 50
    if closes[-1] > e50:
        votes.append(1)
    elif closes[-1] < e50:
        votes.append(-1)
    else:
        votes.append(0)

    # RSI momentum, avoid extreme readings
    if 52 <= r <= 70:
        votes.append(1)
    elif 30 <= r <= 48:
        votes.append(-1)
    else:
        votes.append(0)

    # MACD direction
    if macd_line > signal_line:
        votes.append(1)
    elif macd_line < signal_line:
        votes.append(-1)
    else:
        votes.append(0)

    # Recent price momentum
    if closes[-1] > closes[-4]:
        votes.append(1)
    elif closes[-1] < closes[-4]:
        votes.append(-1)
    else:
        votes.append(0)

    up_votes = votes.count(1)
    down_votes = votes.count(-1)

    if up_votes >= MIN_VOTES and down_votes == 0:
        direction = "UP"
        agreement = up_votes
    elif down_votes >= MIN_VOTES and up_votes == 0:
        direction = "DOWN"
        agreement = down_votes
    else:
        return wait(
            "Indicators do not agree",
            len(clean),
            up_votes=up_votes,
            down_votes=down_votes,
            rsi=round(r, 2),
            adx=round(a, 2)
        )

    return {
        "signal": direction,
        "status": "CONFIRMED",
        "confidence": round(agreement * 20, 1),
        "candles": len(clean),
        "votes": f"{agreement}/5",
        "reason": "Technical indicator agreement",
        "rsi": round(r, 2),
        "adx": round(a, 2)
    }


def analyze_pair(pair, feed, period=60):
    try:
        rows = feed.get_candles(
            pair,
            limit=MAX_CANDLES,
            period=period,
            completed_only=True
        )
        return analyze(rows)
    except Exception as exc:
        return wait("Scanner error: " + str(exc))


def scan(asset, feed, period=60):
    return analyze_pair(asset, feed, period)