import logging
import math

log = logging.getLogger("QXScanner")

MIN_CANDLES = 35


def _value(row, key, index):
    if isinstance(row, dict):
        return float(row[key])
    return float(row[index])


def _parse(rows):
    result = []

    for row in rows:
        try:
            if isinstance(row, dict):
                op = _value(row, "open", 1)
                cl = _value(row, "close", 2)
                hi = _value(row, "high", 3)
                lo = _value(row, "low", 4)
            else:
                # timestamp, open, close, high, low
                op = float(row[1])
                cl = float(row[2])
                hi = float(row[3])
                lo = float(row[4])

            if not all(math.isfinite(x) for x in (op, cl, hi, lo)):
                continue

            if hi < max(op, cl) or lo > min(op, cl) or hi < lo:
                continue

            result.append({
                "open": op,
                "close": cl,
                "high": hi,
                "low": lo
            })
        except (TypeError, ValueError, KeyError, IndexError):
            continue

    return result


def analyze_pair(asset, feed, period=60):
    try:
        rows = feed.get_candles(
            asset,
            period=period,
            limit=180,
            completed_only=True
        )

        candles = _parse(rows)

        if len(candles) < MIN_CANDLES:
            return {
                "symbol": asset,
                "signal": "WAIT",
                "status": "WAIT",
                "confidence": 0,
                "reason": f"Need {MIN_CANDLES} candles; got {len(candles)}",
                "candles": len(candles)
            }

        closes = [x["close"] for x in candles]
        highs = [x["high"] for x in candles]
        lows = [x["low"] for x in candles]

        last = closes[-1]

        def sma(values, length):
            return sum(values[-length:]) / length

        fast = sma(closes, 5)
        slow = sma(closes, 20)

        recent = closes[-6:]
        momentum = recent[-1] - recent[0]

        avg_range = sum(
            highs[i] - lows[i]
            for i in range(-14, 0)
        ) / 14

        if avg_range <= 0:
            return {
                "symbol": asset,
                "signal": "WAIT",
                "status": "WAIT",
                "confidence": 0,
                "reason": "Market range too small",
                "candles": len(candles)
            }

        up_score = 0
        down_score = 0

        if fast > slow:
            up_score += 1
        elif fast < slow:
            down_score += 1

        if momentum > 0:
            up_score += 1
        elif momentum < 0:
            down_score += 1

        if closes[-1] > closes[-2]:
            up_score += 1
        elif closes[-1] < closes[-2]:
            down_score += 1

        if closes[-1] > sma(closes, 10):
            up_score += 1
        elif closes[-1] < sma(closes, 10):
            down_score += 1

        difference = abs(up_score - down_score)

        if difference < 2:
            signal = "WAIT"
            confidence = 0
            reason = "Insufficient indicator agreement"
        elif up_score > down_score:
            signal = "UP"
            confidence = round(up_score / 4, 2)
            reason = "Bullish indicator agreement"
        else:
            signal = "DOWN"
            confidence = round(down_score / 4, 2)
            reason = "Bearish indicator agreement"

        return {
            "symbol": asset,
            "signal": signal,
            "status": "CONFIRMED" if confidence >= 0.75 else "PREVIEW" if signal != "WAIT" else "WAIT",
            "confidence": confidence,
            "reason": reason,
            "candles": len(candles),
            "period": period,
            "fast_sma": round(fast, 6),
            "slow_sma": round(slow, 6),
            "momentum": round(momentum, 6)
        }

    except Exception as exc:
        log.exception("Analysis failed for %s", asset)

        return {
            "symbol": asset,
            "signal": "WAIT",
            "status": "ERROR",
            "confidence": 0,
            "reason": str(exc),
            "candles": 0
        }


def scan_all(assets, feed, period=60, top=100,
             engine="hybrid", include_neutral=True, **kwargs):

    results = []

    for asset in assets[:top]:
        result = analyze_pair(asset, feed, period)
        if include_neutral or result["signal"] != "WAIT":
            results.append(result)

    return {
        "results": results,
        "scanned": len(results),
        "up": sum(1 for x in results if x["signal"] == "UP"),
        "down": sum(1 for x in results if x["signal"] == "DOWN"),
        "waiting": sum(1 for x in results if x["signal"] == "WAIT")
    }