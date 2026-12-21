#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT SMART SIGNAL
M1 | 60 completed candles
EMA 9/21/50 | RSI 14 | ADX 14 | MACD
"""

from math import isfinite

MIN_CANDLES = 60
MIN_ADX = 20
MIN_CONFIDENCE = 80


def ema(values, period):
    if len(values) < period:
        return None

    value = sum(values[:period]) / period
    alpha = 2.0 / (period + 1)

    for item in values[period:]:
        value = alpha * item + (1 - alpha) * value

    return value


def rsi(values, period=14):
    if len(values) < period + 1:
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
    if avg_gain == 0:
        return 0.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def adx(rows, period=14):
    if len(rows) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    tr_values = []

    for i in range(1, len(rows)):
        prev = rows[i - 1]
        curr = rows[i]

        # Candle columns: time, open, high, low, close
        up = curr[2] - prev[2]
        down = prev[3] - curr[3]

        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)

        tr_values.append(max(
            curr[2] - curr[3],
            abs(curr[2] - prev[4]),
            abs(curr[3] - prev[4])
        ))

    dx_values = []

    for i in range(period - 1, len(tr_values)):
        start = i - period + 1
        tr = sum(tr_values[start:i + 1])

        if tr <= 0:
            continue

        pdi = 100 * sum(plus_dm[start:i + 1]) / tr
        mdi = 100 * sum(minus_dm[start:i + 1]) / tr

        if pdi + mdi > 0:
            dx_values.append(
                100 * abs(pdi - mdi) / (pdi + mdi)
            )

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


def macd(values):
    if len(values) < 35:
        return None, None

    lines = []

    for i in range(25, len(values)):
        fast = ema(values[:i + 1], 12)
        slow = ema(values[:i + 1], 26)
        lines.append(fast - slow)

    if len(lines) < 9:
        return None, None

    return lines[-1], ema(lines, 9)


def wait(reason, count=0, **extra):
    result = {
        "signal": "WAIT",
        "confidence": 0,
        "status": "WAIT",
        "reason": reason,
        "note": reason,
        "candles": count
    }
    result.update(extra)
    return result


def analyze(rows):
    if not isinstance(rows, (list, tuple)):
        return wait("Invalid candle data")

    if len(rows) < MIN_CANDLES:
        return wait(
            f"Need 60 completed candles; have {len(rows)}",
            len(rows)
        )

    try:
        clean = []

        for row in rows[-120:]:
            if len(row) < 5:
                return wait("Invalid OHLC candle format")

            ts, op, high, low, close = map(float, row[:5])

            if not all(isfinite(x) for x in
                       (ts, op, high, low, close)):
                return wait("Non-finite candle data")

            if min(op, high, low, close) <= 0:
                return wait("Invalid price")

            if high < max(op, close, low):
                return wait("Invalid candle high")

            if low > min(op, close, high):
                return wait("Invalid candle low")

            clean.append([ts, op, high, low, close])

        if len(clean) < MIN_CANDLES:
            return wait("Not enough valid candles", len(clean))

        closes = [x[4] for x in clean]

        e9 = ema(closes, 9)
        e21 = ema(closes, 21)
        e50 = ema(closes, 50)
        r = rsi(closes, 14)
        a = adx(clean, 14)
        macd_line, macd_signal = macd(closes)

        if any(x is None for x in
               (e9, e21, e50, r, a, macd_line, macd_signal)):
            return wait("Indicator calculation incomplete", len(clean))

        if a < MIN_ADX:
            return wait(
                "ADX below 20: weak trend",
                len(clean),
                adx=round(a, 2),
                rsi=round(r, 2)
            )

        votes = []

        # EMA alignment
        if e9 > e21 > e50:
            votes.append(1)
        elif e9 < e21 < e50:
            votes.append(-1)
        else:
            votes.append(0)

        # Price position
        if closes[-1] > e50:
            votes.append(1)
        elif closes[-1] < e50:
            votes.append(-1)
        else:
            votes.append(0)

        # RSI momentum
        if 55 <= r <= 70:
            votes.append(1)
        elif 30 <= r <= 45:
            votes.append(-1)
        else:
            votes.append(0)

        # MACD
        if macd_line > macd_signal:
            votes.append(1)
        elif macd_line < macd_signal:
            votes.append(-1)
        else:
            votes.append(0)

        # Recent momentum
        if closes[-1] > closes[-4]:
            votes.append(1)
        elif closes[-1] < closes[-4]:
            votes.append(-1)
        else:
            votes.append(0)

        up = votes.count(1)
        down = votes.count(-1)

        if up >= 4 and down == 0:
            direction = "UP"
            agreement = up
        elif down >= 4 and up == 0:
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

        # Technical score only; NOT a win probability.
        confidence = min(95, 80 + (agreement - 4) * 5)

        if confidence < MIN_CONFIDENCE:
            return wait("Score below minimum", len(clean))

        return {
            "signal": direction,
            "confidence": confidence,
            "status": "CONFIRMED",
            "reason": "Indicator agreement",
            "note": "Indicator agreement",
            "candles": len(clean),
            "votes": f"{agreement}/5",
            "ema9": round(e9, 7),
            "ema21": round(e21, 7),
            "ema50": round(e50, 7),
            "rsi": round(r, 2),
            "adx": round(a, 2),
            "macd": round(macd_line, 8),
            "macd_signal": round(macd_signal, 8)
        }

    except Exception as exc:
        return wait("Analysis error: " + str(exc), len(rows))


def analyze_pair(pair, feed, period=60):
    """Dashboard-compatible interface."""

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


def scan_all(assets, feed, engine="hybrid",
             top=300, include_neutral=True, period=60):

    results = []

    for asset in assets:
        result = analyze_pair(asset, feed, period)
        result["asset"] = asset

        if include_neutral or result["signal"] != "WAIT":
            results.append(result)

    results.sort(
        key=lambda x: x.get("confidence", 0),
        reverse=True
    )

    return {
        "engine": "QX QUANT SMART SIGNAL",
        "results": results[:top],
        "scanned": len(results),
        "ready": sum(
            1 for x in results
            if x["signal"] in ("UP", "DOWN")
        )
    }