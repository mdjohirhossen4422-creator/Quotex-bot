#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT SMART SIGNAL ENGINE
M1 | EMA 9/21/50 | RSI 14 | ADX 14 | MACD
Signal-only. No guaranteed win rate.
"""

from math import isfinite


MIN_CANDLES = 60
MIN_ADX = 20
MIN_CONFIDENCE = 80


def ema(values, period):
    if len(values) < period:
        return None

    alpha = 2.0 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result

    return result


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
    return 100.0 - (100.0 / (1.0 + rs))


def adx(rows, period=14):
    if len(rows) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    trs = []

    for i in range(1, len(rows)):
        prev = rows[i - 1]
        curr = rows[i]

        # Candle format: [timestamp, open, high, low, close]
        up = curr[2] - prev[2]
        down = prev[3] - curr[3]

        plus_dm.append(
            up if up > down and up > 0 else 0.0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0.0
        )

        trs.append(max(
            curr[2] - curr[3],
            abs(curr[2] - prev[4]),
            abs(curr[3] - prev[4])
        ))

    dx_values = []

    for i in range(period - 1, len(trs)):
        start = i - period + 1

        tr = sum(trs[start:i + 1])

        if tr <= 0:
            continue

        plus = sum(plus_dm[start:i + 1])
        minus = sum(minus_dm[start:i + 1])

        pdi = 100.0 * plus / tr
        mdi = 100.0 * minus / tr

        total = pdi + mdi

        if total > 0:
            dx_values.append(
                100.0 * abs(pdi - mdi) / total
            )

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


def macd(values):
    if len(values) < 35:
        return None, None

    macd_values = []

    for i in range(25, len(values)):
        fast = ema(values[:i + 1], 12)
        slow = ema(values[:i + 1], 26)

        if fast is None or slow is None:
            continue

        macd_values.append(fast - slow)

    if len(macd_values) < 9:
        return None, None

    line = macd_values[-1]
    signal = ema(macd_values, 9)

    return line, signal


def wait(reason, candles=0, **extra):
    result = {
        "signal": "WAIT",
        "confidence": 0,
        "reason": reason,
        "candles": candles
    }

    result.update(extra)
    return result


def analyze(rows):
    """
    Input:
      rows = [
        [timestamp, open, high, low, close],
        ...
      ]

    Output:
      signal = UP / DOWN / WAIT
    """

    if not isinstance(rows, (list, tuple)):
        return wait("Invalid candle data")

    if len(rows) < MIN_CANDLES:
        return wait(
            f"Need {MIN_CANDLES} completed candles; "
            f"have {len(rows)}",
            len(rows)
        )

    try:
        candles = rows[-MIN_CANDLES:]

        clean = []

        for row in candles:
            if len(row) < 5:
                return wait("Invalid OHLC candle format")

            ts, op, high, low, close = map(float, row[:5])

            if not all(isfinite(x) for x in
                       (ts, op, high, low, close)):
                return wait("Invalid candle values")

            if min(op, high, low, close) <= 0:
                return wait("Invalid candle price")

            if high < max(op, close, low):
                return wait("Invalid candle high")

            if low > min(op, close, high):
                return wait("Invalid candle low")

            clean.append([ts, op, high, low, close])

        closes = [x[4] for x in clean]

        e9 = ema(closes, 9)
        e21 = ema(closes, 21)
        e50 = ema(closes, 50)

        r = rsi(closes, 14)
        a = adx(clean, 14)

        macd_line, macd_signal = macd(closes)

        indicators = [
            e9, e21, e50, r, a,
            macd_line, macd_signal
        ]

        if any(x is None for x in indicators):
            return wait(
                "Indicator calculation incomplete",
                len(clean)
            )

        if a < MIN_ADX:
            return wait(
                "Weak trend: ADX below 20",
                len(clean),
                adx=round(a, 2)
            )

        votes = []

        # 1. EMA trend alignment
        if e9 > e21 > e50:
            votes.append(1)
        elif e9 < e21 < e50:
            votes.append(-1)
        else:
            votes.append(0)

        # 2. Price vs EMA 50
        if closes[-1] > e50:
            votes.append(1)
        elif closes[-1] < e50:
            votes.append(-1)
        else:
            votes.append(0)

        # 3. RSI momentum
        if 55 <= r <= 70:
            votes.append(1)
        elif 30 <= r <= 45:
            votes.append(-1)
        else:
            votes.append(0)

        # 4. MACD direction
        if macd_line > macd_signal:
            votes.append(1)
        elif macd_line < macd_signal:
            votes.append(-1)
        else:
            votes.append(0)

        # 5. Recent price movement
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

        # Conservative trend-strength score.
        confidence = min(
            95,
            80 + (agreement - 4) * 5
        )

        if confidence < MIN_CONFIDENCE:
            return wait(
                "Confidence below minimum",
                len(clean)
            )

        return {
            "signal": direction,
            "confidence": confidence,
            "reason": "Strong indicator agreement",
            "candles": len(clean),
            "votes": f"{agreement}/5",
            "ema9": round(e9, 6),
            "ema21": round(e21, 6),
            "ema50": round(e50, 6),
            "rsi": round(r, 2),
            "adx": round(a, 2),
            "macd": round(macd_line, 8),
            "macd_signal": round(macd_signal, 8)
        }

    except Exception as exc:
        return wait(
            "Analysis error: " + str(exc),
            len(rows)
        )


def scan(asset, feed, period=60):
    """
    Compatible with CandleStore.get(asset, limit).
    """

    try:
        rows = feed.get(asset, 100)
        return analyze(rows)

    except Exception as exc:
        return wait("Feed error: " + str(exc))


def scan_all(assets, feed, engine="hybrid",
             top=300, include_neutral=True, period=60):
    """
    Dashboard-compatible scan interface.
    """

    results = []

    for asset in assets:
        result = scan(asset, feed, period)

        result["asset"] = asset
        result["engine"] = "QX QUANT SMART SIGNAL"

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