#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""QX QUANT M1 technical signal scanner."""

from math import isfinite

MIN_CANDLES = 60
MIN_ADX = 18
MIN_VOTES = 4


def ema(values, period):
    if len(values) < period:
        return None
    value = sum(values[:period]) / period
    alpha = 2 / (period + 1)
    for x in values[period:]:
        value = alpha * x + (1 - alpha) * value
    return value


def rsi(values, period=14):
    if len(values) <= period:
        return None
    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]
    gains = [max(x, 0) for x in changes[-period:]]
    losses = [max(-x, 0) for x in changes[-period:]]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - 100 / (1 + rs)


def macd(values):
    if len(values) < 35:
        return None, None
    line = []
    for i in range(26, len(values) + 1):
        part = values[:i]
        line.append(
            ema(part, 12) - ema(part, 26)
        )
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
        prev = rows[i - 1]
        curr = rows[i]

        up = curr[2] - prev[2]
        down = prev[3] - curr[3]

        plus_dm.append(
            up if up > down and up > 0 else 0
        )
        minus_dm.append(
            down if down > up and down > 0 else 0
        )
        trs.append(max(
            curr[2] - curr[3],
            abs(curr[2] - prev[4]),
            abs(curr[3] - prev[4])
        ))

    dx = []
    for i in range(period - 1, len(trs)):
        start = i - period + 1
        tr = sum(trs[start:i + 1])
        if tr <= 0:
            continue

        pdi = 100 * sum(
            plus_dm[start:i + 1]
        ) / tr
        mdi = 100 * sum(
            minus_dm[start:i + 1]
        ) / tr

        if pdi + mdi:
            dx.append(
                100 * abs(pdi - mdi) / (pdi + mdi)
            )

    if len(dx) < period:
        return None
    return sum(dx[-period:]) / period


def wait(reason, count=0, **extra):
    result = {
        "signal": "WAIT",
        "status": "WAIT",
        "confidence": 0,
        "candles": count,
        "note": reason,
        "reason": reason
    }
    result.update(extra)
    return result


def analyze(rows):
    if not isinstance(rows, (list, tuple)):
        return wait("Invalid candle data")

    if len(rows) < MIN_CANDLES:
        return wait(
            "Collecting completed M1 candles",
            len(rows)
        )

    try:
        clean = []
        for row in rows[-120:]:
            if len(row) < 5:
                return wait("Invalid OHLC row")

            ts, op, high, low, close = map(
                float, row[:5]
            )

            if not all(isfinite(x) for x in (
                ts, op, high, low, close
            )):
                return wait("Invalid numeric candle")

            if min(op, high, low, close) <= 0:
                return wait("Invalid candle price")

            if high < max(op, close, low):
                return wait("Invalid candle high")

            if low > min(op, close, high):
                return wait("Invalid candle low")

            clean.append([
                ts, op, high, low, close
            ])

        if len(clean) < MIN_CANDLES:
            return wait("Not enough valid candles", len(clean))

        closes = [x[4] for x in clean]

        e9 = ema(closes, 9)
        e21 = ema(closes, 21)
        e50 = ema(closes, 50)
        r = rsi(closes)
        a = adx(clean)
        m_line, m_signal = macd(closes)

        if any(x is None for x in (
            e9, e21, e50, r, a, m_line, m_signal
        )):
            return wait("Indicator calculation incomplete")

        if a < MIN_ADX:
            return wait(
                "Weak trend: ADX below minimum",
                len(clean),
                adx=round(a, 2),
                rsi=round(r, 2)
            )

        votes = []

        if e9 > e21 > e50:
            votes.append(1)
        elif e9 < e21 < e50:
            votes.append(-1)
        else:
            votes.append(0)

        if closes[-1] > e50:
            votes.append(1)
        elif closes[-1] < e50:
            votes.append(-1)
        else:
            votes.append(0)

        if 52 <= r <= 70:
            votes.append(1)
        elif 30 <= r <= 48:
            votes.append(-1)
        else:
            votes.append(0)

        if m_line > m_signal:
            votes.append(1)
        elif m_line < m_signal:
            votes.append(-1)
        else:
            votes.append(0)

        if closes[-1] > closes[-4]:
            votes.append(1)
        elif closes[-1] < closes[-4]:
            votes.append(-1)
        else:
            votes.append(0)

        up = votes.count(1)
        down = votes.count(-1)

        if up >= MIN_VOTES and down == 0:
            direction = "UP"
            agreement = up
        elif down >= MIN_VOTES and up == 0:
            direction = "DOWN"
            agreement = down
        else:
            return wait(
                "Indicator disagreement",
                len(clean),
                up_votes=up,
                down_votes=down,
                adx=round(a, 2),
                rsi=round(r, 2)
            )

        score = int(agreement * 20)

        return {
            "signal": direction,
            "status": "CONFIRMED",
            "confidence": score,
            "candles": len(clean),
            "votes": f"{agreement}/5",
            "note": "Technical indicators agree",
            "rsi": round(r, 2),
            "adx": round(a, 2)
        }

    except Exception as exc:
        return wait("Analysis error: " + str(exc))


def analyze_pair(pair, feed, period=60):
    try:
        rows = feed.get_candles(
            pair,
            period=period,
            limit=120,
            completed_only=True
        )
        return analyze(rows)
    except Exception as exc:
        return wait("Feed error: " + str(exc))


def scan(asset, feed, period=60):
    return analyze_pair(asset, feed, period)