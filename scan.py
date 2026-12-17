#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUOTEX M1 OTC technical scanner. Signal-only; no auto trading."""
import math
import time
import statistics

ENGINE_NAME = "30+70 ADAPTIVE CONSENSUS"
SCANNER_COUNT, CONFIRMATION_COUNT, SENSOR_COUNT = 30, 70, 100
DEFAULT_PERIOD = 60
PREVIEW_MIN_CANDLES = 3
MIN_CANDLES = 8
MIN_SCANNER_AGREEMENT = 0.50
MIN_CONFIRMATION_AGREEMENT = 0.50
MIN_FINAL_CONFIDENCE = 0.52


def num(v, default=0.0):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError, OverflowError):
        return default


def normalize_candles(rows):
    out = []
    for r in rows or []:
        if isinstance(r, dict):
            ts = r.get("timestamp", r.get("time", r.get("ts", 0)))
            op, cl, hi, lo = (num(r.get(k)) for k in ("open", "close", "high", "low"))
        elif isinstance(r, (list, tuple)) and len(r) >= 5:
            ts, op, cl, hi, lo = r[:5]
            op, cl, hi, lo = map(num, (op, cl, hi, lo))
        else:
            continue
        if min(op, cl, hi, lo) <= 0:
            continue
        out.append({"timestamp": num(ts), "open": op, "close": cl,
                    "high": max(hi, op, cl), "low": min(lo, op, cl)})
    unique = {x["timestamp"]: x for x in out}
    return sorted(unique.values(), key=lambda x: x["timestamp"])


def ema(values, period):
    if not values:
        return []
    alpha = 2.0 / (period + 1)
    result = [values[0]]
    for v in values[1:]:
        result.append(alpha * v + (1-alpha) * result[-1])
    return result


def rsi(values, period=14):
    if len(values) < 2:
        return 50.0
    changes = [values[i] - values[i-1] for i in range(1, len(values))]
    recent = changes[-period:]
    gains = sum(max(x, 0) for x in recent) / len(recent)
    losses = sum(max(-x, 0) for x in recent) / len(recent)
    if losses == 0:
        return 100.0 if gains > 0 else 50.0
    return 100 - 100 / (1 + gains / losses)


def market_context(candles):
    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]
    last = candles[-1]
    e9, e21, e34 = ema(closes, 9), ema(closes, 21), ema(closes, 34)
    fast, slow = ema(closes, 12), ema(closes, 26)
    macd_values = [fast[i] - slow[i] for i in range(len(closes))]
    macd_signal = ema(macd_values, 9)[-1]
    ranges = [max(highs[i]-lows[i], abs(highs[i]-closes[i-1]),
                   abs(lows[i]-closes[i-1])) for i in range(1, len(candles))]
    body = last["close"] - last["open"]
    candle_range = max(last["high"] - last["low"], 1e-12)
    upper = last["high"] - max(last["open"], last["close"])
    lower = min(last["open"], last["close"]) - last["low"]
    return {
        "closes": closes, "opens": opens, "price": closes[-1],
        "previous": closes[-2], "ema9": e9[-1], "ema21": e21[-1],
        "ema34": e34[-1], "rsi": rsi(closes),
        "macd": macd_values[-1], "macd_signal": macd_signal,
        "momentum": closes[-1] - closes[max(0, len(closes)-4)],
        "atr": statistics.mean(ranges[-14:]) if ranges else 0,
        "body": body, "body_ratio": abs(body)/candle_range,
        "upper": upper, "lower": lower,
        "high": max(highs[:-1]) if len(highs) > 1 else highs[-1],
        "low": min(lows[:-1]) if len(lows) > 1 else lows[-1],
        "range": candle_range,
    }


def vote(condition):
    return 1 if condition else -1


def scanner_votes(c):
    p = c["price"]
    ref = c["closes"][max(0, len(c["closes"])-4)]
    conditions = [
        c["ema9"] > c["ema21"], c["ema21"] > c["ema34"],
        p > c["ema9"], p > c["ema21"], p > c["ema34"],
        c["ema9"] > c["ema34"], c["momentum"] > 0, c["momentum"] < 0,
        p > c["previous"], p < c["previous"], p > ref, p < ref,
        c["rsi"] > 50, c["rsi"] > 55, c["rsi"] < 50, c["rsi"] < 45,
        c["rsi"] < 70, c["rsi"] > 30,
        c["macd"] > c["macd_signal"], c["macd"] < c["macd_signal"],
        c["macd"] > 0, c["macd"] < 0,
        p > c["high"], p < c["low"],
        p > (c["high"]+c["low"])/2, p < (c["high"]+c["low"])/2,
        c["body"] > 0 and c["body_ratio"] > .35,
        c["body"] < 0 and c["body_ratio"] > .35,
        c["lower"] > c["upper"], c["upper"] > c["lower"],
    ]
    return [vote(x) for x in conditions]


def confirmation_votes(c):
    conditions = [
        c["ema9"] > c["ema21"], c["ema21"] > c["ema34"],
        c["price"] > c["ema9"], c["price"] > c["ema21"],
        c["price"] > c["ema34"], c["momentum"] > 0,
        c["momentum"] > 0, c["price"] > c["previous"],
        c["rsi"] > 50, c["rsi"] > 52, c["rsi"] < 50,
        c["macd"] > c["macd_signal"], c["macd"] > 0,
        c["macd"] < c["macd_signal"], c["body"] > 0,
        c["body"] > 0 and c["body_ratio"] > .4,
        c["lower"] > c["upper"], c["price"] > c["high"],
        c["price"] < c["low"], c["atr"] > 0,
    ]
    # 20 indicator conditions expanded to a 70-vote weighted confirmation score.
    weights = [4] * 10 + [3] * 10
    return [vote(cond) for cond, weight in zip(conditions, weights) for _ in range(weight)]


def score(votes):
    up, down = sum(x > 0 for x in votes), sum(x < 0 for x in votes)
    direction = "UP" if up > down else "DOWN" if down > up else "WAIT"
    return {"up": up, "down": down, "direction": direction,
            "agreement": max(up, down) / max(1, len(votes))}


def preview_analysis(candles):
    c = market_context(candles)
    # Early-data preview uses only available closed OHLC candles.
    votes = [
        vote(c["price"] > c["previous"]),
        vote(c["momentum"] > 0),
        vote(c["price"] > c["ema9"]),
        vote(c["body"] > 0),
        vote(c["lower"] > c["upper"]),
        vote(c["rsi"] >= 50),
    ]
    s = score(votes)
    direction = s["direction"] if s["agreement"] >= 0.60 else "WAIT"
    signal = direction if direction in ("UP", "DOWN") else "WAIT"
    return {
        "type": signal, "signal": signal, "direction": signal,
        "bias": s["direction"], "status": "PREVIEW" if signal != "WAIT" else "WAIT",
        "confidence": round(s["agreement"] * 0.65, 4),
        "agreement": round(s["agreement"], 4),
        "candles": len(candles), "required_candles": MIN_CANDLES,
        "scanner_count": SCANNER_COUNT, "confirmation_count": CONFIRMATION_COUNT,
        "sensor_count": SENSOR_COUNT,
        "reason": "PREVIEW only — fewer than 8 closed M1 candles; not confirmed"
                  if signal != "WAIT" else "Early candles show no clear directional bias",
        "engine": ENGINE_NAME, "timeframe": "M1",
    }


def analyze_candles(candles):
    candles = normalize_candles(candles)
    count = len(candles)
    if count < PREVIEW_MIN_CANDLES:
        return {
            "type": "WAIT", "signal": "WAIT", "direction": "WAIT", "bias": "WAIT",
            "status": "WAIT", "confidence": 0, "agreement": 0,
            "candles": count, "required_candles": MIN_CANDLES,
            "reason": "Need at least 3 genuine closed M1 candles for preview",
            "engine": ENGINE_NAME, "timeframe": "M1",
        }
    if count < MIN_CANDLES:
        return preview_analysis(candles)

    c = market_context(candles)
    primary = score(scanner_votes(c))
    confirm = score(confirmation_votes(c))
    combined = score(scanner_votes(c) + confirmation_votes(c))
    confidence = primary["agreement"]*.30 + confirm["agreement"]*.45 + combined["agreement"]*.25
    bias = combined["direction"]
    reasons = []
    if bias == "WAIT": reasons.append("Votes are tied")
    if primary["direction"] != bias: reasons.append("Scanner disagreement")
    if confirm["direction"] != bias: reasons.append("Confirmation disagreement")
    if primary["agreement"] < MIN_SCANNER_AGREEMENT: reasons.append("Scanner agreement low")
    if confirm["agreement"] < MIN_CONFIRMATION_AGREEMENT: reasons.append("Confirmation agreement low")
    if confidence < MIN_FINAL_CONFIDENCE: reasons.append("Confidence below threshold")
    confirmed = not reasons and bias in ("UP", "DOWN")
    signal = bias if confirmed else "WAIT"
    return {
        "type": signal, "signal": signal, "direction": signal, "bias": bias,
        "status": "CONFIRMED" if confirmed else "WAIT",
        "confidence": round(confidence, 4), "agreement": round(combined["agreement"], 4),
        "scanner_up": primary["up"], "scanner_down": primary["down"],
        "scanner_agreement": round(primary["agreement"], 4),
        "confirmation_up": confirm["up"], "confirmation_down": confirm["down"],
        "confirmation_agreement": round(confirm["agreement"], 4),
        "total_up": combined["up"], "total_down": combined["down"],
        "sensor_count": SENSOR_COUNT, "scanner_count": SCANNER_COUNT,
        "confirmation_count": CONFIRMATION_COUNT, "candles": count,
        "required_candles": MIN_CANDLES, "rsi": round(c["rsi"], 2),
        "price": c["price"], "ema9": c["ema9"], "ema21": c["ema21"],
        "ema34": c["ema34"], "macd": c["macd"], "macd_signal": c["macd_signal"],
        "reasons": reasons, "reason": "Consensus confirmed" if confirmed else " | ".join(reasons),
        "engine": ENGINE_NAME, "timeframe": "M1",
    }


def get_pair_candles(feed, asset, period=60, limit=200):
    if feed is None: return []
    try:
        if hasattr(feed, "get_candles"):
            return normalize_candles(feed.get_candles(asset, period=period, limit=limit))
        if hasattr(feed, "store"):
            return normalize_candles(feed.store.get_candles(asset, period=period, limit=limit))
    except Exception:
        return []
    return []


def scan_all(assets=None, feed=None, engine="hybrid", top=300,
             include_neutral=True, period=DEFAULT_PERIOD, **kwargs):
    started = time.time()
    results, ready, preview, waiting = [], 0, 0, 0
    up_count = down_count = 0
    asset_list = list(assets or [])
    for asset in asset_list:
        candles = get_pair_candles(feed, asset, period, 200)
        analysis = analyze_candles(candles)
        analysis.update({"asset": asset, "pair": asset, "symbol": asset})
        if len(candles) >= MIN_CANDLES: ready += 1
        elif len(candles) >= PREVIEW_MIN_CANDLES: preview += 1
        else: waiting += 1
        if analysis["signal"] == "UP": up_count += 1
        elif analysis["signal"] == "DOWN": down_count += 1
        if include_neutral or analysis["signal"] != "WAIT": results.append(analysis)
    results.sort(key=lambda x: (x["status"] == "CONFIRMED",
                                x["status"] == "PREVIEW",
                                x["confidence"], x["agreement"]), reverse=True)
    return {
        "engine": ENGINE_NAME, "timeframe": "M1", "period": int(period),
        "sensor_count": SENSOR_COUNT, "scanner_count": SCANNER_COUNT,
        "confirmation_count": CONFIRMATION_COUNT, "scanned": len(asset_list),
        "ready": ready, "preview": preview, "waiting": waiting,
        "signal_count": up_count + down_count, "up_count": up_count,
        "down_count": down_count, "results": results[:max(1, int(top))],
        "scan_meta": {"duration": round(time.time()-started, 3),
                      "minimum_candles": MIN_CANDLES,
                      "preview_minimum_candles": PREVIEW_MIN_CANDLES,
                      "ready": ready, "preview": preview, "waiting": waiting,
                      "total_sensors": SENSOR_COUNT,
                      "scanner_sensors": SCANNER_COUNT,
                      "confirmation_sensors": CONFIRMATION_COUNT},
        "message": "Technical score is not a win probability. Signal only.",
    }


def analyze(asset, feed, period=DEFAULT_PERIOD):
    result = analyze_candles(get_pair_candles(feed, asset, period, 200))
    result.update({"asset": asset, "pair": asset})
    return result


if __name__ == "__main__":
    print(ENGINE_NAME, "| M1 | signal-only")