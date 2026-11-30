#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Quotex OTC 10-engine hybrid scanner.
Signal-only. No automatic trading.

This scanner creates analysis signals only. It does not connect to a
broker account, place trades, or guarantee outcomes.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import time

from candle_store import CandleStore, PERIODS
from analysis import (
    Analysis,
    analyze,
    analyze_smart,
    analyze_ensemble,
    analyze_pa,
    analyze_discipline,
)
from payout import DEFAULT_PAYOUT


PERIOD_LABEL = {60: "M1"}
ENGINE_COUNT = 10


# =========================================================
# BASIC HELPERS
# =========================================================

def parse_periods(spec):
    if not spec or str(spec).strip().lower() == "all":
        return list(PERIODS)
    try:
        values = [int(x.strip()) for x in str(spec).split(",") if x.strip()]
        return values or list(PERIODS)
    except ValueError as exc:
        raise SystemExit("Invalid period list") from exc


def _action(value):
    value = str(value or "").upper().strip()
    return {
        "UP": "CALL",
        "BUY": "CALL",
        "DOWN": "PUT",
        "SELL": "PUT",
    }.get(value, value)


def _number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def _safe_int(value, default=0):
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return default


def _candles(candles):
    """Validate candles in [timestamp, open, close, high, low] format."""
    opens, closes, highs, lows = [], [], [], []
    for candle in candles:
        if len(candle) < 5:
            raise ValueError("Invalid candle format; expected 5 fields")
        ts, op, close, high, low = (_number(x) for x in candle[:5])
        if None in (ts, op, close, high, low):
            raise ValueError("Non-finite candle value")
        if high < max(op, close) or low > min(op, close) or high < low:
            raise ValueError("Invalid OHLC candle")
        opens.append(op)
        closes.append(close)
        highs.append(high)
        lows.append(low)
    return opens, closes, highs, lows


def _ema(values, period):
    if len(values) < period:
        return None
    k = 2.0 / (period + 1)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = value * k + result * (1.0 - k)
    return result


def _ema_series(values, period):
    if len(values) < period:
        return [None] * len(values)
    output = [None] * (period - 1)
    value = sum(values[:period]) / period
    output.append(value)
    k = 2.0 / (period + 1)
    for item in values[period:]:
        value = item * k + value * (1.0 - k)
        output.append(value)
    return output


def _rsi(values, period=14):
    if len(values) <= period:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(x, 0.0) for x in changes]
    losses = [max(-x, 0.0) for x in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def entry_plan(period, last_time, now, expiry_candles=1):
    period = max(1, int(period))
    last_time = int(last_time)
    now = float(now)
    expiry_candles = max(1, int(expiry_candles))
    next_time = last_time + period
    boundary = (int(now // period) + 1) * period
    entry = max(next_time, boundary)
    expiry = entry + period * expiry_candles
    return {
        "entry_at": entry,
        "expiry_at": expiry,
        "entry_in": max(0, int(entry - now)),
        "expires_in": max(0, int(expiry - now)),
        "expiry_candles": expiry_candles,
    }


# =========================================================
# RESULT HELPERS
# =========================================================

def _result(asset, period, candles, engine, score, reasons, values):
    if score >= 2.0:
        action = "CALL"
    elif score <= -2.0:
        action = "PUT"
    else:
        action = "NEUTRAL"

    # This is a heuristic strength score, not a win probability.
    confidence = min(1.0, abs(float(score)) / 5.0)
    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=True,
        action=action,
        score=round(abs(score) * 20),
        bull=max(0, int(math.ceil(score))),
        bear=max(0, int(math.ceil(-score))),
        reasons=reasons,
        values=values,
        note=f"{engine}: score {score:.2f}",
        engine=engine,
        confidence=confidence,
    )


def _wait(asset, period, candles, engine, required):
    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=False,
        action="NEUTRAL",
        engine=engine,
        confidence=0.0,
        values={
            "status": "WAIT",
            "required": required,
            "available": len(candles),
        },
        note=f"{engine.upper()} WAIT: {len(candles)}/{required} candles",
    )


# =========================================================
# ENGINE 5: AI SENSOR
# =========================================================

def analyze_ai_sensor(asset, period, candles):
    if len(candles) < 25:
        return _wait(asset, period, candles, "ai_sensor", 25)
    opens, closes, highs, lows = _candles(candles)
    score, reasons = 0.0, []

    ema9 = _ema(closes, 9)
    ema21 = _ema(closes, 21)
    if ema9 is not None and ema21 is not None:
        if ema9 > ema21:
            score += 1.5
            reasons.append("EMA9 above EMA21")
        elif ema9 < ema21:
            score -= 1.5
            reasons.append("EMA9 below EMA21")

    momentum = closes[-1] - closes[-6]
    if momentum > 0:
        score += 1
        reasons.append("Positive 5-candle momentum")
    elif momentum < 0:
        score -= 1
        reasons.append("Negative 5-candle momentum")

    rsi_value = _rsi(closes)
    if rsi_value is not None:
        if 52 <= rsi_value <= 70:
            score += 1
            reasons.append("RSI bullish zone")
        elif 30 <= rsi_value <= 48:
            score -= 1
            reasons.append("RSI bearish zone")
        elif rsi_value < 25:
            score += 0.5
            reasons.append("RSI oversold")
        elif rsi_value > 75:
            score -= 0.5
            reasons.append("RSI overbought")

    span = highs[-1] - lows[-1]
    body = closes[-1] - opens[-1]
    body_strength = abs(body) / span if span > 0 else 0.0
    if body_strength >= 0.55 and body != 0:
        score += 1 if body > 0 else -1
        reasons.append("Strong candle body")

    if closes[-1] > max(highs[-6:-1]):
        score += 0.5
        reasons.append("Recent high breakout")
    elif closes[-1] < min(lows[-6:-1]):
        score -= 0.5
        reasons.append("Recent low breakdown")

    return _result(
        asset, period, candles, "ai_sensor", score, reasons,
        {
            "ema9": ema9,
            "ema21": ema21,
            "rsi": rsi_value,
            "momentum": momentum,
            "body_strength": body_strength,
        },
    )


# =========================================================
# ENGINE 6: EMA TREND
# =========================================================

def analyze_ema_trend(asset, period, candles):
    if len(candles) < 52:
        return _wait(asset, period, candles, "ema_trend", 52)
    _, closes, _, _ = _candles(candles)
    ema9 = _ema(closes, 9)
    ema21 = _ema(closes, 21)
    ema50 = _ema(closes, 50)
    prev9 = _ema(closes[:-1], 9)
    prev21 = _ema(closes[:-1], 21)
    score, reasons = 0.0, []

    if ema9 > ema21 > ema50:
        score += 3
        reasons.append("EMA 9/21/50 bullish alignment")
    elif ema9 < ema21 < ema50:
        score -= 3
        reasons.append("EMA 9/21/50 bearish alignment")

    if closes[-1] > ema50:
        score += 1
        reasons.append("Price above EMA50")
    elif closes[-1] < ema50:
        score -= 1
        reasons.append("Price below EMA50")

    if prev9 is not None and prev21 is not None:
        if ema9 > prev9 and ema21 > prev21:
            score += 0.5
            reasons.append("EMA slopes rising")
        elif ema9 < prev9 and ema21 < prev21:
            score -= 0.5
            reasons.append("EMA slopes falling")

    return _result(
        asset, period, candles, "ema_trend", score, reasons,
        {"ema9": ema9, "ema21": ema21, "ema50": ema50},
    )


# =========================================================
# ENGINE 7: RSI MOMENTUM
# =========================================================

def analyze_rsi_momentum(asset, period, candles):
    if len(candles) < 20:
        return _wait(asset, period, candles, "rsi_momentum", 20)
    _, closes, _, _ = _candles(candles)
    current = _rsi(closes)
    previous = _rsi(closes[:-1])
    score, reasons = 0.0, []

    if current is not None:
        if 52 <= current <= 68:
            score += 2
            reasons.append("RSI bullish momentum")
        elif 32 <= current <= 48:
            score -= 2
            reasons.append("RSI bearish momentum")
        elif current < 25:
            score += 1
            reasons.append("RSI deeply oversold")
        elif current > 75:
            score -= 1
            reasons.append("RSI deeply overbought")

    if current is not None and previous is not None:
        if current > previous + 1:
            score += 0.5
            reasons.append("RSI rising")
        elif current < previous - 1:
            score -= 0.5
            reasons.append("RSI falling")

    return _result(
        asset, period, candles, "rsi_momentum", score, reasons,
        {"rsi": current, "previous_rsi": previous},
    )


# =========================================================
# ENGINE 8: MACD
# =========================================================

def analyze_macd(asset, period, candles):
    if len(candles) < 34:
        return _wait(asset, period, candles, "macd", 34)
    _, closes, _, _ = _candles(candles)
    fast = _ema_series(closes, 12)
    slow = _ema_series(closes, 26)
    macd_line = [
        None if a is None or b is None else a - b
        for a, b in zip(fast, slow)
    ]
    valid_macd = [x for x in macd_line if x is not None]
    valid_signal = _ema_series(valid_macd, 9)
    signal_line = [None] * (len(macd_line) - len(valid_signal)) + valid_signal
    index = len(closes) - 1

    if macd_line[index] is None or signal_line[index] is None:
        return _wait(asset, period, candles, "macd", 34)

    histogram = macd_line[index] - signal_line[index]
    previous_histogram = 0.0
    if index > 0 and macd_line[index - 1] is not None and signal_line[index - 1] is not None:
        previous_histogram = macd_line[index - 1] - signal_line[index - 1]

    score, reasons = 0.0, []
    if histogram > 0:
        score += 2
        reasons.append("MACD above signal")
    elif histogram < 0:
        score -= 2
        reasons.append("MACD below signal")

    if histogram > previous_histogram:
        score += 0.5
        reasons.append("MACD histogram rising")
    elif histogram < previous_histogram:
        score -= 0.5
        reasons.append("MACD histogram falling")

    return _result(
        asset, period, candles, "macd", score, reasons,
        {
            "macd": macd_line[index],
            "macd_signal": signal_line[index],
            "histogram": histogram,
        },
    )


# =========================================================
# ENGINE 9: BOLLINGER BANDS
# =========================================================

def analyze_bollinger(asset, period, candles):
    if len(candles) < 22:
        return _wait(asset, period, candles, "bollinger", 22)
    _, closes, _, _ = _candles(candles)
    window = closes[-20:]
    middle = sum(window) / 20.0
    variance = sum((x - middle) ** 2 for x in window) / 20.0
    sd = math.sqrt(variance)
    upper, lower = middle + 2 * sd, middle - 2 * sd
    score, reasons = 0.0, []

    if closes[-1] < lower:
        score += 2
        reasons.append("Close below lower Bollinger band")
    elif closes[-1] > upper:
        score -= 2
        reasons.append("Close above upper Bollinger band")
    elif closes[-1] > middle:
        score += 1
        reasons.append("Price above Bollinger middle")
    elif closes[-1] < middle:
        score -= 1
        reasons.append("Price below Bollinger middle")

    return _result(
        asset, period, candles, "bollinger", score, reasons,
        {"upper": upper, "middle": middle, "lower": lower, "sd": sd},
    )


# =========================================================
# ENGINE 10: SUPPORT / RESISTANCE
# =========================================================

def analyze_support_resistance(asset, period, candles):
    if len(candles) < 30:
        return _wait(asset, period, candles, "support_resistance", 30)
    _, closes, highs, lows = _candles(candles)
    resistance = max(highs[-21:-1])
    support = min(lows[-21:-1])
    price = closes[-1]
    width = max(resistance - support, abs(price) * 0.00001)
    score, reasons = 0.0, []

    if price > resistance:
        score += 2
        reasons.append("Resistance breakout")
    elif price < support:
        score -= 2
        reasons.append("Support breakdown")
    elif (price - support) / width < 0.15:
        score += 1.5
        reasons.append("Price near support")
    elif (resistance - price) / width < 0.15:
        score -= 1.5
        reasons.append("Price near resistance")
    else:
        reasons.append("Price inside support/resistance range")

    return _result(
        asset, period, candles, "support_resistance", score, reasons,
        {"support": support, "resistance": resistance, "price": price},
    )


# =========================================================
# ENGINE REGISTRY: 10 ENGINES
# =========================================================

ENGINE_FUNCTIONS = {
    "rule": analyze,
    "smart": analyze_smart,
    "ensemble": analyze_ensemble,
    "pa": analyze_pa,
    "ai_sensor": analyze_ai_sensor,
    "ema_trend": analyze_ema_trend,
    "rsi_momentum": analyze_rsi_momentum,
    "macd": analyze_macd,
    "bollinger": analyze_bollinger,
    "support_resistance": analyze_support_resistance,
}


# =========================================================
# ENGINE CONFIDENCE
# =========================================================

def _engine_confidence(result, name):
    if name == "rule":
        bull = _safe_int(getattr(result, "bull", 0))
        bear = _safe_int(getattr(result, "bear", 0))
        total = bull + bear
        return min(1.0, abs(bull - bear) / total) if total else 0.0

    value = _number(getattr(result, "confidence", None))
    if value is not None:
        if value > 1:
            value /= 100.0
        return max(0.0, min(1.0, value))

    bull = _safe_int(getattr(result, "bull", 0))
    bear = _safe_int(getattr(result, "bear", 0))
    total = bull + bear
    return max(0.0, min(1.0, abs(bull - bear) / total)) if total else 0.0


# =========================================================
# HYBRID ENGINE: 10-ENGINE VOTING
# =========================================================

def analyze_hybrid(
    asset,
    period,
    candles,
    confidence_threshold=0.55,
    min_agreement=3,
):
    results, errors = {}, {}
    for name, function in ENGINE_FUNCTIONS.items():
        try:
            results[name] = function(asset, period, candles)
        except Exception as exc:
            errors[name] = str(exc)

    votes = {"CALL": [], "PUT": []}
    details = {}
    ready = 0
    reasons = []

    for name in ENGINE_FUNCTIONS:
        result = results.get(name)
        if result is None:
            details[name] = {
                "action": "ERROR",
                "confidence": 0,
                "note": errors.get(name, "Engine unavailable"),
            }
            continue

        if not getattr(result, "enough", False):
            result_values = getattr(result, "values", None) or {}
            details[name] = {
                "action": "WAIT",
                "confidence": 0,
                "note": getattr(result, "note", ""),
                "required": result_values.get("required"),
                "available": result_values.get("available"),
            }
            continue

        ready += 1
        action = _action(getattr(result, "action", "NEUTRAL"))
        if action not in ("CALL", "PUT"):
            action = "NEUTRAL"

        confidence = _engine_confidence(result, name)
        details[name] = {
            "action": action,
            "confidence": round(confidence * 100, 1),
            "note": getattr(result, "note", ""),
        }

        if action in votes:
            votes[action].append({
                "engine": name,
                "confidence": confidence,
            })

        for reason in (getattr(result, "reasons", []) or [])[:2]:
            reasons.append(f"{name.upper()}: {reason}")

    calls, puts = votes["CALL"], votes["PUT"]
    if len(calls) > len(puts):
        direction, agreeing = "CALL", calls
    elif len(puts) > len(calls):
        direction, agreeing = "PUT", puts
    else:
        direction, agreeing = "NEUTRAL", []

    average_confidence = (
        sum(item["confidence"] for item in agreeing) / len(agreeing)
        if agreeing else 0.0
    )
    agreement = len(agreeing) / ready if ready else 0.0
    combined = average_confidence * 0.70 + agreement * 0.30

    final_action = "NEUTRAL"
    if (
        ready >= 3
        and direction in ("CALL", "PUT")
        and len(agreeing) >= min_agreement
        and combined >= confidence_threshold
    ):
        final_action = direction

    if ready < 3:
        note = f"WAIT: {ready}/{ENGINE_COUNT} engines ready"
    elif final_action == "NEUTRAL":
        note = f"WAIT: {len(agreeing)}/{ready} agreement; score {combined * 100:.1f}%"
    else:
        note = f"HYBRID {final_action}: {len(agreeing)}/{ready}; score {combined * 100:.1f}%"

    for name, error in errors.items():
        reasons.append(f"{name.upper()} ERROR: {error}")

    base = next(
        (item for item in results.values() if getattr(item, "enough", False)),
        None,
    )

    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=ready >= 3,
        action=final_action,
        score=round(combined * 100),
        bull=len(calls),
        bear=len(puts),
        reasons=reasons,
        values={
            "engine_votes": details,
            "call_votes": len(calls),
            "put_votes": len(puts),
            "neutral_votes": ready - len(calls) - len(puts),
            "ready_engines": ready,
            "total_engines": ENGINE_COUNT,
            "agreement": round(agreement * 100, 1),
            "confidence_score": round(combined * 100, 1),
            "threshold": confidence_threshold * 100,
        },
        note=note,
        engine="hybrid",
        confidence=combined,
        regime=getattr(base, "regime", "") if base else "",
    )


# =========================================================
# ENGINE VOTE SUMMARY
# =========================================================

def aggregate_engine_votes(rows):
    summary = {
        name: {
            "CALL": 0,
            "PUT": 0,
            "NEUTRAL": 0,
            "WAIT": 0,
            "ERROR": 0,
            "confidence": 0.0,
        }
        for name in ENGINE_FUNCTIONS
    }
    confidence_totals = {name: [] for name in ENGINE_FUNCTIONS}

    for row in rows:
        votes = (row.get("values") or {}).get("engine_votes") or {}
        for name in ENGINE_FUNCTIONS:
            vote = votes.get(name) or {}
            action = str(vote.get("action", "WAIT")).upper()
            if action not in summary[name]:
                action = "WAIT"
            summary[name][action] += 1
            confidence = _number(vote.get("confidence"))
            if confidence is not None:
                confidence_totals[name].append(confidence)

    for name, values in confidence_totals.items():
        if values:
            summary[name]["confidence"] = round(sum(values) / len(values), 1)
    return summary


# =========================================================
# MARKET FILTER
# =========================================================

def is_dead(candles, window=20):
    if len(candles) < window:
        return False
    return all(float(candle[1]) == float(candle[2]) for candle in candles[-window:])


# =========================================================
# MAIN SCANNER
# =========================================================

def scan_all(
    store,
    periods=None,
    engine="hybrid",
    top=200,
    include_neutral=True,
    min_candles=0,
    expiry_candles=1,
    skip_dead=False,
    gate=False,
    gate_threshold=0.55,
    payout=DEFAULT_PAYOUT,
):
    periods = list(periods or PERIODS)
    engines = dict(ENGINE_FUNCTIONS)
    engines["hybrid"] = analyze_hybrid
    engines["discipline"] = analyze_discipline
    function = engines.get(engine, analyze_hybrid)

    try:
        pairs = store.series(min_candles=min_candles, periods=periods)
    except Exception as exc:
        return {
            "engine": engine,
            "error": str(exc),
            "message": "CANDLE DATABASE ERROR",
            "signals": [],
            "scanned": 0,
            "ready": 0,
            "waiting": 0,
            "signal_count": 0,
            "call_count": 0,
            "put_count": 0,
            "engine_votes": {},
        }

    now = time.time()
    signals, history, errors, vote_rows = [], [], [], []
    waiting = ready = dead = 0

    for asset, period in pairs:
        try:
            candles = store.load(asset, period, limit=5000)
            candle_count = len(candles)
            history.append({
                "asset": asset,
                "period": period,
                "candles": candle_count,
            })

            if not candles:
                waiting += 1
                continue

            if skip_dead and is_dead(candles):
                dead += 1
                continue

            result = function(asset, period, candles)
            values = getattr(result, "values", None) or {}
            vote_rows.append({
                "asset": asset,
                "period": period,
                "values": values,
            })

            action = _action(getattr(result, "action", "NEUTRAL"))
            if action not in ("CALL", "PUT"):
                action = "NEUTRAL"

            if not getattr(result, "enough", False):
                waiting += 1
                signals.append({
                    "asset": asset,
                    "symbol": asset,
                    "period": period,
                    "label": PERIOD_LABEL.get(period, str(period) + "s"),
                    "action": "WAIT",
                    "direction": "NEUTRAL",
                    "signal": "WAIT",
                    "display_signal": "WAIT",
                    "score": 0,
                    "bull": getattr(result, "bull", 0) or 0,
                    "bear": getattr(result, "bear", 0) or 0,
                    "regime": getattr(result, "regime", ""),
                    "confidence": 0,
                    "candles": candle_count,
                    "reasons": getattr(result, "reasons", []) or [],
                    "reason": getattr(result, "note", "") or "Waiting for candles",
                    "note": getattr(result, "note", ""),
                    "values": values,
                    "gate": None,
                    "entry_at": None,
                    "expiry_at": None,
                    "entry_in": None,
                    "expires_in": None,
                    "enough": False,
                })
                continue

            ready += 1
            if action == "NEUTRAL" and not include_neutral:
                continue

            plan = entry_plan(
                period,
                int(candles[-1][0]),
                now,
                expiry_candles,
            )
            direction = (
                "UP" if action == "CALL"
                else "DOWN" if action == "PUT"
                else "NEUTRAL"
            )

            signals.append({
                "asset": asset,
                "symbol": asset,
                "period": period,
                "label": PERIOD_LABEL.get(period, str(period) + "s"),
                "action": action,
                "direction": direction,
                "signal": direction,
                "display_signal": direction,
                "score": getattr(result, "score", 0),
                "bull": getattr(result, "bull", 0),
                "bear": getattr(result, "bear", 0),
                "regime": getattr(result, "regime", ""),
                "confidence": getattr(result, "confidence", 0),
                "candles": getattr(result, "candles", candle_count),
                "reasons": getattr(result, "reasons", []) or [],
                "reason": "; ".join(map(str, getattr(result, "reasons", []) or [])),
                "note": getattr(result, "note", ""),
                "values": values,
                "gate": None,
                "enough": True,
                **plan,
            })

        except Exception as exc:
            message = f"{asset} {period}: {exc!r}"
            errors.append(message)
            print("PAIR SCAN ERROR:", message, flush=True)

    signals.sort(
        key=lambda row: (
            row["action"] not in ("CALL", "PUT"),
            -float(row.get("confidence") or 0),
        )
    )

    call_count = sum(row["action"] == "CALL" for row in signals)
    put_count = sum(row["action"] == "PUT" for row in signals)

    return {
        "engine": engine,
        "periods": periods,
        "now": int(now),
        "scanned": len(pairs),
        "ready": ready,
        "waiting": waiting,
        "dead": dead,
        "call_count": call_count,
        "put_count": put_count,
        "signal_count": call_count + put_count,
        "engine_votes": aggregate_engine_votes(vote_rows),
        "errors": errors[:20],
        "history": history[:100],
        "message": (
            "NO CANDLES IN DATABASE" if not pairs
            else "WAITING FOR SUFFICIENT CANDLES" if ready == 0
            else f"SCAN COMPLETE: {ready} PAIRS ANALYZED"
        ),
        "gate": False,
        "gated_out": 0,
        "signals": signals[:top] if top else signals,
    }


# =========================================================
# COMMAND LINE
# =========================================================

def main():
    parser = argparse.ArgumentParser(description="Quotex OTC 10-engine signal scanner")
    parser.add_argument("periods", nargs="?", default="60")
    parser.add_argument("--db", default="data/candles.db")
    parser.add_argument("--top", type=int, default=200)
    parser.add_argument(
        "--engine",
        choices=list(ENGINE_FUNCTIONS) + ["hybrid", "discipline"],
        default="hybrid",
    )
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()

    if not os.path.exists(args.db):
        raise SystemExit("Candle database not found: " + args.db)

    store = CandleStore(args.db)
    try:
        while True:
            report = scan_all(
                store,
                parse_periods(args.periods),
                engine=args.engine,
                top=args.top,
                include_neutral=args.all,
            )
            print(json.dumps(report, indent=2, default=str), flush=True)
            if not args.watch:
                break
            time.sleep(15)
    except KeyboardInterrupt:
        print("Scanner stopped")
    finally:
        store.close()


if __name__ == "__main__":
    main()