"""
Quotex OTC M1 Hybrid Scanner
Signal-only analysis. No auto-trading.
Requires the existing candle_store.py with CandleStore and PERIODS.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, asdict
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

try:
    from candle_store import PERIODS
except Exception:
    PERIODS = [60]

try:
    from payout import DEFAULT_PAYOUT
except Exception:
    DEFAULT_PAYOUT = 0.82

# Start analysis after 30 completed candles. EMA50 is optional during warm-up.
MIN_CANDLES = 30
MIN_READY = 5
MIN_AGREEMENT = 0.65
MIN_CONFIDENCE = 0.58
ENGINE_COUNT = 16


@dataclass
class Analysis:
    enough: bool = False
    action: str = "NEUTRAL"
    direction: str = "WAIT"
    confidence: float = 0.0
    agreement: float = 0.0
    calls: int = 0
    puts: int = 0
    neutral: int = 0
    ready: int = 0
    total: int = ENGINE_COUNT
    reason: str = "WAIT — NOT ENOUGH CONFIRMED CANDLES"
    values: Optional[dict] = None

    def to_dict(self):
        return asdict(self)


def _get(obj: Any, *names: str, default=None):
    for name in names:
        if isinstance(obj, dict) and name in obj:
            return obj[name]
        if hasattr(obj, name):
            return getattr(obj, name)
    return default


def _num(value, default=None):
    try:
        x = float(value)
        if math.isfinite(x):
            return x
    except (TypeError, ValueError):
        pass
    return default


def _normalize_candles(raw: Any) -> List[dict]:
    if raw is None:
        return []
    if isinstance(raw, dict):
        # Some stores return {"candles": [...]} or a mapping keyed by index.
        nested = raw.get("candles")
        if isinstance(nested, (list, tuple)):
            raw = nested
        else:
            raw = [raw]
    out = []
    for item in raw:
        o = _num(_get(item, "open", "o"))
        h = _num(_get(item, "high", "h"))
        l = _num(_get(item, "low", "l"))
        c = _num(_get(item, "close", "c"))
        if None in (o, h, l, c):
            continue
        if h < l:
            h, l = l, h
        h = max(h, o, c)
        l = min(l, o, c)
        out.append({
            "open": o, "high": h, "low": l, "close": c,
            "volume": _num(_get(item, "volume", "v"), 0.0) or 0.0,
            "timestamp": _get(item, "timestamp", "time", "ts", default=0),
        })
    out.sort(key=lambda x: x["timestamp"] or 0)
    # Remove duplicate timestamps, keeping the latest record.
    dedup = {}
    for candle in out:
        key = candle["timestamp"]
        if key:
            dedup[key] = candle
        else:
            dedup[(len(dedup), candle["close"])] = candle
    return list(dedup.values())


def _ema(values: Sequence[float], period: int) -> Optional[float]:
    if len(values) < period:
        return None
    alpha = 2.0 / (period + 1.0)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = value * alpha + result * (1.0 - alpha)
    return result


def _rsi(values: Sequence[float], period: int = 14) -> Optional[float]:
    if len(values) < period + 1:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(x, 0.0) for x in changes[-period:]]
    losses = [max(-x, 0.0) for x in changes[-period:]]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _vote(direction: str, strength: float, reason: str) -> dict:
    direction = direction if direction in ("CALL", "PUT") else "NEUTRAL"
    return {"vote": direction, "direction": direction, "strength": round(max(0, min(1, strength)), 3), "reason": reason}


def _engine_votes(candles: List[dict]) -> Dict[str, dict]:
    closes = [x["close"] for x in candles]
    opens = [x["open"] for x in candles]
    highs = [x["high"] for x in candles]
    lows = [x["low"] for x in candles]
    last = candles[-1]
    prev = candles[-2]
    c, o, h, l = last["close"], last["open"], last["high"], last["low"]
    body = c - o
    rng = max(h - l, 1e-12)
    body_ratio = abs(body) / rng
    recent = closes[-10:]
    delta = c - closes[-6] if len(closes) >= 6 else c - closes[0]
    ema9, ema21, ema50 = _ema(closes, 9), _ema(closes, 21), _ema(closes, 50)
    rsi = _rsi(closes, 14)
    votes = {}

    def add(name, direction, strength, why):
        votes[name] = _vote(direction, strength, why)

    # 1. Candle momentum
    add("candle_momentum", "CALL" if body > 0 else "PUT" if body < 0 else "NEUTRAL",
        min(1, body_ratio), "শেষ ক্যান্ডেলের body direction")

    # 2. EMA 9/21
    add("ema_9_21", "CALL" if ema9 and ema21 and ema9 > ema21 else
        "PUT" if ema9 and ema21 and ema9 < ema21 else "NEUTRAL",
        0.72 if ema9 and ema21 else 0, "EMA 9 বনাম EMA 21")

    # 3. EMA 21 trend
    add("ema_21_slope", "CALL" if ema21 and c > ema21 else
        "PUT" if ema21 and c < ema21 else "NEUTRAL",
        0.62 if ema21 else 0, "Price বনাম EMA 21")

    # 4. EMA 50 (only when enough candles exist)
    add("ema_50_trend", "CALL" if ema50 and c > ema50 else
        "PUT" if ema50 and c < ema50 else "NEUTRAL",
        0.68 if ema50 else 0, "EMA 50 trend; warm-up হলে neutral")

    # 5. RSI
    if rsi is None:
        rd = "NEUTRAL"
    elif rsi >= 55:
        rd = "CALL"
    elif rsi <= 45:
        rd = "PUT"
    else:
        rd = "NEUTRAL"
    add("rsi_momentum", rd, 0.65 if rsi is not None else 0, f"RSI={rsi:.1f}" if rsi is not None else "RSI warm-up")

    # 6. MACD-like EMA spread
    e12, e26 = _ema(closes, 12), _ema(closes, 26)
    md = "CALL" if e12 and e26 and e12 > e26 else "PUT" if e12 and e26 and e12 < e26 else "NEUTRAL"
    add("macd_trend", md, 0.66 if e12 and e26 else 0, "EMA 12/26 spread")

    # 7. Recent price slope
    add("price_slope", "CALL" if delta > 0 else "PUT" if delta < 0 else "NEUTRAL",
        0.60, "শেষ কয়েকটি close-এর পরিবর্তন")

    # 8. Breakout
    prior_high, prior_low = max(highs[-11:-1]), min(lows[-11:-1])
    bd = "CALL" if c > prior_high else "PUT" if c < prior_low else "NEUTRAL"
    add("range_breakout", bd, 0.78 if bd != "NEUTRAL" else 0.35, "শেষ 10 candle range breakout")

    # 9. Support / resistance proximity rejection
    support, resistance = min(lows[-20:]), max(highs[-20:])
    near_support = (c - support) / max(c, 1e-12) < 0.0008
    near_resistance = (resistance - c) / max(c, 1e-12) < 0.0008
    sr = "CALL" if near_support and c >= o else "PUT" if near_resistance and c <= o else "NEUTRAL"
    add("support_resistance", sr, 0.58 if sr != "NEUTRAL" else 0.25, "20-candle support/resistance")

    # 10. Bollinger-style location
    window = closes[-20:]
    mean = sum(window) / len(window)
    variance = sum((x - mean) ** 2 for x in window) / len(window)
    sd = math.sqrt(variance)
    bb = "CALL" if c > mean + 0.15 * sd else "PUT" if c < mean - 0.15 * sd else "NEUTRAL"
    add("bollinger_position", bb, 0.55, "20-candle mean and volatility band")

    # 11. Candle strength / close location
    close_pos = (c - l) / rng
    cd = "CALL" if close_pos >= 0.70 and body > 0 else "PUT" if close_pos <= 0.30 and body < 0 else "NEUTRAL"
    add("candle_strength", cd, 0.66 if cd != "NEUTRAL" else 0.25, "Close location in candle")

    # 12. Consecutive candle pressure
    last3 = candles[-3:]
    up3 = sum(1 for x in last3 if x["close"] > x["open"])
    dn3 = sum(1 for x in last3 if x["close"] < x["open"])
    add("three_candle_pressure", "CALL" if up3 >= 2 else "PUT" if dn3 >= 2 else "NEUTRAL",
        0.58, "শেষ 3 candle pressure")

    # 13. Higher-high / lower-low structure
    hh = highs[-1] > highs[-2] and lows[-1] >= lows[-2]
    ll = lows[-1] < lows[-2] and highs[-1] <= highs[-2]
    add("market_structure", "CALL" if hh else "PUT" if ll else "NEUTRAL",
        0.62 if hh or ll else 0.25, "Higher-high / lower-low structure")

    # 14. Pullback continuation
    pullback = (ema9 is not None and ema21 is not None and
                ((ema9 > ema21 and c >= ema9 and prev["close"] < prev["open"]) or
                 (ema9 < ema21 and c <= ema9 and prev["close"] > prev["open"])))
    pd = "CALL" if pullback and ema9 > ema21 else "PUT" if pullback and ema9 < ema21 else "NEUTRAL"
    add("pullback_continuation", pd, 0.57 if pullback else 0.25, "Trend pullback continuation")

    # 15. Volatility expansion
    avg_range = sum((x["high"] - x["low"]) for x in candles[-11:-1]) / 10
    vd = "CALL" if rng > avg_range * 1.25 and body > 0 else "PUT" if rng > avg_range * 1.25 and body < 0 else "NEUTRAL"
    add("volatility_expansion", vd, 0.61 if vd != "NEUTRAL" else 0.25, "Range expansion with candle direction")

    # 16. Fast/slow consensus
    fast = sum(1 for key in ("candle_momentum", "price_slope", "candle_strength", "three_candle_pressure")
               if votes[key]["vote"] == "CALL")
    fast_put = sum(1 for key in ("candle_momentum", "price_slope", "candle_strength", "three_candle_pressure")
                   if votes[key]["vote"] == "PUT")
    slow = sum(1 for key in ("ema_9_21", "ema_21_slope", "ema_50_trend", "macd_trend")
               if votes[key]["vote"] == "CALL")
    slow_put = sum(1 for key in ("ema_9_21", "ema_21_slope", "ema_50_trend", "macd_trend")
                   if votes[key]["vote"] == "PUT")
    consensus = "CALL" if fast >= 3 and slow >= 2 else "PUT" if fast_put >= 3 and slow_put >= 2 else "NEUTRAL"
    add("fast_slow_consensus", consensus, 0.70 if consensus != "NEUTRAL" else 0.25,
        "Fast and slow engine agreement")
    return votes


def analyze_16(candles: Sequence[dict], min_candles: int = MIN_CANDLES) -> Analysis:
    data = _normalize_candles(candles)
    count = len(data)
    if count < min_candles:
        return Analysis(reason=f"WAIT — {count}/{min_candles} COMPLETED CANDLES")
    if count < 3:
        return Analysis(reason="WAIT — NOT ENOUGH DATA")
    votes = _engine_votes(data)
    active = [v for v in votes.values() if v["vote"] in ("CALL", "PUT")]
    calls = sum(1 for v in active if v["vote"] == "CALL")
    puts = sum(1 for v in active if v["vote"] == "PUT")
    neutral = len(votes) - len(active)
    ready = len(active)
    if ready < MIN_READY:
        return Analysis(enough=True, calls=calls, puts=puts, neutral=neutral,
                        ready=ready, reason="WAIT — TOO FEW ACTIVE ENGINE VOTES",
                        values={"engine_votes": votes})
    winner = "CALL" if calls > puts else "PUT" if puts > calls else "NEUTRAL"
    agreement = max(calls, puts) / max(ready, 1)
    strengths = [v["strength"] for v in active if v["vote"] == winner]
    confidence = (sum(strengths) / len(strengths)) * agreement if strengths and winner != "NEUTRAL" else 0
    action = winner if agreement >= MIN_AGREEMENT and confidence >= MIN_CONFIDENCE and abs(calls - puts) >= 3 else "NEUTRAL"
    direction = "UP" if action == "CALL" else "DOWN" if action == "PUT" else "WAIT"
    reason = (f"{action} — {max(calls, puts)}/{ready} active votes agree"
              if action != "NEUTRAL" else
              f"WAIT — agreement {agreement:.0%}, confidence {confidence:.0%}")
    return Analysis(True, action, direction, round(confidence, 3), round(agreement, 3),
                    calls, puts, neutral, ready, ENGINE_COUNT, reason,
                    {"engine_votes": votes})


def analyze_hybrid(candles, confidence_threshold=MIN_CONFIDENCE, min_agreement=MIN_AGREEMENT):
    result = analyze_16(candles)
    if result.action in ("CALL", "PUT") and (
        result.confidence < confidence_threshold or result.agreement < min_agreement
    ):
        result.action, result.direction = "NEUTRAL", "WAIT"
        result.reason = "WAIT — HYBRID FILTER"
    return result


def _parse_series_item(item):
    if isinstance(item, dict):
        asset = _get(item, "asset", "symbol", "pair", "name")
        period = _get(item, "period", "timeframe", default=60)
        return asset, int(period or 60)
    if isinstance(item, (tuple, list)) and len(item) >= 2:
        return item[0], int(item[1] or 60)
    return None, 60


def _load_series(store, asset, period, limit=5000):
    # Support the known CandleStore.load signatures without masking data errors.
    try:
        raw = store.load(asset, period, limit=limit)
    except TypeError:
        try:
            raw = store.load(asset, period, limit)
        except TypeError:
            raw = store.load(asset, period)
    return _normalize_candles(raw)


def scan_all(store, periods=None, engine="hybrid", top=200, include_neutral=True,
             min_candles=0, expiry_candles=1, skip_dead=False, gate=False,
             gate_threshold=0.55, payout=DEFAULT_PAYOUT):
    selected_periods = [int(x) for x in (periods or PERIODS or [60])]
    rows = []
    scanned = ready_count = waiting = 0
    errors = []

    try:
        series = store.series(min_candles=0)
    except TypeError:
        series = store.series()
    except Exception as exc:
        return {
            "engine": "16-FAMILY HYBRID", "periods": selected_periods,
            "scanned": 0, "ready": 0, "waiting": 0, "signal_count": 0,
            "signals": [], "error": f"STORE SERIES ERROR: {exc}"
        }

    available = []
    for item in series or []:
        asset, period = _parse_series_item(item)
        if asset and period in selected_periods:
            available.append((str(asset), period))

    for asset, period in available:
        scanned += 1
        try:
            candles = _load_series(store, asset, period)
            count = len(candles)
            if count < MIN_CANDLES:
                waiting += 1
                if include_neutral:
                    rows.append({
                        "symbol": asset, "asset": asset, "period": period,
                        "action": "NEUTRAL", "signal": "WAIT", "direction": "WAIT",
                        "score": 0, "confidence": 0, "agreement": 0,
                        "candles": count, "ready": False,
                        "reason": f"WAIT — {count}/{MIN_CANDLES} COMPLETED CANDLES",
                        "values": {"engine_votes": {}},
                    })
                continue

            result = analyze_hybrid(candles)
            ready_count += 1
            values = result.values or {}
            action = result.action
            row = {
                "symbol": asset, "asset": asset, "pair": asset, "period": period,
                "action": action, "signal": result.direction,
                "direction": result.direction, "score": result.confidence,
                "confidence": result.confidence, "agreement": result.agreement,
                "bull": result.calls, "bear": result.puts,
                "calls": result.calls, "puts": result.puts,
                "neutral": result.neutral, "ready": True,
                "ready_engines": result.ready, "total_engines": result.total,
                "candles": count, "reason": result.reason,
                "reasons": [result.reason], "values": values,
                "engine_votes": values.get("engine_votes", {}),
                "entry": {"type": "next_candle", "expiry_candles": int(expiry_candles)},
                "expiry_candles": int(expiry_candles),
            }
            if action in ("CALL", "PUT") or include_neutral:
                rows.append(row)
            else:
                waiting += 1
        except Exception as exc:
            errors.append(f"{asset}/{period}: {exc}")
            waiting += 1
            if include_neutral:
                rows.append({
                    "symbol": asset, "asset": asset, "period": period,
                    "action": "NEUTRAL", "signal": "WAIT", "direction": "WAIT",
                    "score": 0, "confidence": 0, "candles": 0,
                    "ready": False, "reason": f"SCAN ERROR: {exc}",
                    "values": {"engine_votes": {}},
                })

    rows.sort(key=lambda r: (
        1 if r.get("action") in ("CALL", "PUT") else 0,
        r.get("confidence", 0), r.get("agreement", 0)
    ), reverse=True)
    if top and int(top) > 0:
        rows = rows[:int(top)]
    signals = [r for r in rows if r.get("action") in ("CALL", "PUT")]
    return {
        "engine": "16-FAMILY HYBRID", "periods": selected_periods,
        "scanned": scanned, "ready": ready_count, "waiting": waiting,
        "dead": 0, "gate": bool(gate), "gated_out": 0,
        "signal_count": len(signals), "signals": rows,
        "errors": errors[:20], "min_candles": MIN_CANDLES,
        "message": "LIVE ANALYSIS — SIGNALS ARE NOT GUARANTEED",
    }


if __name__ == "__main__":
    import json
    import argparse
    from candle_store import CandleStore

    parser = argparse.ArgumentParser(description="Quotex OTC M1 hybrid scanner")
    parser.add_argument("--periods", default="60")
    parser.add_argument("--top", type=int, default=200)
    args = parser.parse_args()
    period_list = [int(x.strip()) for x in args.periods.split(",") if x.strip()]
    db = CandleStore()
    try:
        print(json.dumps(scan_all(db, periods=period_list, top=args.top), ensure_ascii=False, indent=2))
    finally:
        close = getattr(db, "close", None)
        if callable(close):
            close()