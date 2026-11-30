#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Quotex OTC 10-engine hybrid scanner.
Signal-only. No automatic trading.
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

ENGINE_FUNCTIONS = {
    "rule": analyze,
    "smart": analyze_smart,
    "ensemble": analyze_ensemble,
    "pa": analyze_pa,
    "ai_sensor": None,
    "ema_trend": None,
    "rsi_momentum": None,
    "macd": None,
    "bollinger": None,
    "support_resistance": None,
}


# =========================================================
# BASIC HELPERS
# =========================================================

def parse_periods(spec):
    if not spec or spec.strip().lower() == "all":
        return list(PERIODS)

    try:
        values = [
            int(x.strip())
            for x in spec.split(",")
            if x.strip()
        ]
        return values or list(PERIODS)
    except ValueError:
        raise SystemExit("Invalid period list")


def entry_plan(period, last_time, now, expiry_candles=1):
    next_time = int(last_time) + period
    boundary = (int(now // period) + 1) * period

    entry = max(next_time, boundary)
    expiry = entry + period * max(1, int(expiry_candles))

    return {
        "entry_at": entry,
        "expiry_at": expiry,
        "entry_in": max(0, int(entry - now)),
        "expires_in": max(0, int(expiry - now)),
        "expiry_candles": max(1, int(expiry_candles)),
    }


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
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def _candles(candles):
    """Candle format: [timestamp, open, close, high, low]."""

    o = [float(c[1]) for c in candles]
    c = [float(x[2]) for x in candles]
    h = [float(x[3]) for x in candles]
    l = [float(x[4]) for x in candles]

    for i in range(len(c)):
        if not all(
            math.isfinite(x)
            for x in (o[i], c[i], h[i], l[i])
        ):
            raise ValueError("Non-finite candle value")

        if (
            h[i] < max(o[i], c[i])
            or l[i] > min(o[i], c[i])
            or h[i] < l[i]
        ):
            raise ValueError("Invalid OHLC candle")

    return o, c, h, l


def _ema(values, period):
    if len(values) < period:
        return None

    k = 2.0 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = value * k + result * (1 - k)

    return result


def _ema_series(values, period):
    if len(values) < period:
        return [None] * len(values)

    out = [None] * (period - 1)
    value = sum(values[:period]) / period
    out.append(value)

    k = 2.0 / (period + 1)

    for x in values[period:]:
        value = x * k + value * (1 - k)
        out.append(value)

    return out


def _rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period

    if al == 0:
        return 100.0 if ag > 0 else 50.0

    return 100 - 100 / (1 + ag / al)


# =========================================================
# RESULT HELPERS
# =========================================================

def _result(asset, period, candles, engine, score, reasons, values):
    action = (
        "CALL" if score >= 2
        else "PUT" if score <= -2
        else "NEUTRAL"
    )

    confidence = min(1.0, abs(score) / 5.0)

    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=True,
        action=action,
        score=round(abs(score) * 20),
        bull=max(0, int(score)),
        bear=max(0, int(-score)),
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
        confidence=0,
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

    o, c, h, l = _candles(candles)

    score = 0.0
    reasons = []

    e9 = _ema(c[-40:], 9)
    e21 = _ema(c[-40:], 21)

    if e9 is not None and e21 is not None:
        if e9 > e21:
            score += 1.5
            reasons.append("EMA9 above EMA21")
        elif e9 < e21:
            score -= 1.5
            reasons.append("EMA9 below EMA21")

    momentum = c[-1] - c[-6]

    if momentum > 0:
        score += 1
        reasons.append("Positive 5-candle momentum")
    elif momentum < 0:
        score -= 1
        reasons.append("Negative 5-candle momentum")

    r = _rsi(c)

    if r is not None:
        if 52 <= r <= 70:
            score += 1
            reasons.append("RSI bullish zone")
        elif 30 <= r <= 48:
            score -= 1
            reasons.append("RSI bearish zone")
        elif r < 25:
            score += 0.5
            reasons.append("RSI oversold")
        elif r > 75:
            score -= 0.5
            reasons.append("RSI overbought")

    span = h[-1] - l[-1]
    body = c[-1] - o[-1]
    strength = abs(body) / span if span else 0

    if strength >= 0.55:
        score += 1 if body > 0 else -1
        reasons.append("Strong candle body")

    if c[-1] > max(h[-6:-1]):
        score += 0.5
        reasons.append("Recent high breakout")
    elif c[-1] < min(l[-6:-1]):
        score -= 0.5
        reasons.append("Recent low breakdown")

    return _result(
        asset, period, candles, "ai_sensor",
        score, reasons,
        {
            "ema9": e9,
            "ema21": e21,
            "rsi": r,
            "momentum": momentum,
            "body_strength": strength,
        },
    )


# =========================================================
# ENGINE 6: EMA TREND
# =========================================================

def analyze_ema_trend(asset, period, candles):
    if len(candles) < 52:
        return _wait(asset, period, candles, "ema_trend", 52)

    _, c, _, _ = _candles(candles)

    e9 = _ema(c, 9)
    e21 = _ema(c, 21)
    e50 = _ema(c, 50)

    p9 = _ema(c[:-1], 9)
    p21 = _ema(c[:-1], 21)

    score = 0.0
    reasons = []

    if e9 > e21 > e50:
        score += 3
        reasons.append("EMA 9/21/50 bullish alignment")
    elif e9 < e21 < e50:
        score -= 3
        reasons.append("EMA 9/21/50 bearish alignment")

    if c[-1] > e50:
        score += 1
        reasons.append("Price above EMA50")
    elif c[-1] < e50:
        score -= 1
        reasons.append("Price below EMA50")

    if e9 > p9 and e21 > p21:
        score += 0.5
        reasons.append("EMA slopes rising")
    elif e9 < p9 and e21 < p21:
        score -= 0.5
        reasons.append("EMA slopes falling")

    return _result(
        asset, period, candles, "ema_trend",
        score, reasons,
        {"ema9": e9, "ema21": e21, "ema50": e50},
    )


# =========================================================
# ENGINE 7: RSI MOMENTUM
# =========================================================

def analyze_rsi_momentum(asset, period, candles):
    if len(candles) < 20:
        return _wait(asset, period, candles, "rsi_momentum", 20)

    _, c, _, _ = _candles(candles)

    r = _rsi(c)
    prev = _rsi(c[:-1])

    score = 0.0
    reasons = []

    if r is not None:
        if 52 <= r <= 68:
            score += 2
            reasons.append("RSI bullish momentum")
        elif 32 <= r <= 48:
            score -= 2
            reasons.append("RSI bearish momentum")
        elif r < 25:
            score += 1
            reasons.append("RSI deeply oversold")
        elif r > 75:
            score -= 1
            reasons.append("RSI deeply overbought")

    if prev is not None and r is not None:
        if r > prev + 1:
            score += 0.5
            reasons.append("RSI rising")
        elif r < prev - 1:
            score -= 0.5
            reasons.append("RSI falling")

    return _result(
        asset, period, candles, "rsi_momentum",
        score, reasons,
        {"rsi": r, "previous_rsi": prev},
    )


# =========================================================
# ENGINE 8: MACD
# =========================================================

def analyze_macd(asset, period, candles):
    if len(candles) < 40:
        return _wait(asset, period, candles, "macd", 40)

    _, c, _, _ = _candles(candles)

    fast = _ema_series(c, 12)
    slow = _ema_series(c, 26)

    line = [
        None if a is None or b is None else a - b
        for a, b in zip(fast, slow)
    ]

    valid = [x for x in line if x is not None]
    sig_valid = _ema_series(valid, 9)

    signal = (
        [None] * (len(line) - len(sig_valid))
        + sig_valid
    )

    i = len(c) - 1

    if line[i] is None or signal[i] is None:
        return _wait(asset, period, candles, "macd", 40)

    score = 0.0
    reasons = []

    hist = line[i] - signal[i]

    prev_hist = (
        line[i - 1] - signal[i - 1]
        if line[i - 1] is not None and signal[i - 1] is not None
        else 0
    )

    if hist > 0:
        score += 2
        reasons.append("MACD above signal")
    elif hist < 0:
        score -= 2
        reasons.append("MACD below signal")

    if hist > prev_hist:
        score += 0.5
        reasons.append("MACD histogram rising")
    elif hist < prev_hist:
        score -= 0.5
        reasons.append("MACD histogram falling")

    return _result(
        asset, period, candles, "macd",
        score, reasons,
        {
            "macd": line[i],
            "macd_signal": signal[i],
            "histogram": hist,
        },
    )


# =========================================================
# ENGINE 9: BOLLINGER BANDS
# =========================================================

def analyze_bollinger(asset, period, candles):
    if len(candles) < 22:
        return _wait(asset, period, candles, "bollinger", 22)

    _, c, _, _ = _candles(candles)

    window = c[-20:]
    mid = sum(window) / 20

    variance = sum(
        (x - mid) ** 2 for x in window
    ) / 20

    sd = math.sqrt(variance)

    upper = mid + 2 * sd
    lower = mid - 2 * sd

    score = 0.0
    reasons = []

    if c[-1] < lower:
        score += 2
        reasons.append("Close below lower Bollinger band")
    elif c[-1] > upper:
        score -= 2
        reasons.append("Close above upper Bollinger band")
    elif c[-1] > mid:
        score += 1
        reasons.append("Price above Bollinger middle")
    elif c[-1] < mid:
        score -= 1
        reasons.append("Price below Bollinger middle")

    return _result(
        asset, period, candles, "bollinger",
        score, reasons,
        {
            "upper": upper,
            "middle": mid,
            "lower": lower,
            "sd": sd,
        },
    )


# =========================================================
# ENGINE 10: SUPPORT / RESISTANCE
# =========================================================

def analyze_support_resistance(asset, period, candles):
    if len(candles) < 30:
        return _wait(
            asset, period, candles,
            "support_resistance", 30
        )

    _, c, h, l = _candles(candles)

    recent_h = h[-21:-1]
    recent_l = l[-21:-1]

    resistance = max(recent_h)
    support = min(recent_l)
    price = c[-1]

    width = max(
        resistance - support,
        abs(price) * 0.00001
    )

    score = 0.0
    reasons = []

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
        asset, period, candles,
        "support_resistance", score, reasons,
        {
            "support": support,
            "resistance": resistance,
            "price": price,
        },
    )


# Register engines 5-10.
ENGINE_FUNCTIONS.update({
    "ai_sensor": analyze_ai_sensor,
    "ema_trend": analyze_ema_trend,
    "rsi_momentum": analyze_rsi_momentum,
    "macd": analyze_macd,
    "bollinger": analyze_bollinger,
    "support_resistance": analyze_support_resistance,
})


# =========================================================
# ENGINE CONFIDENCE
# =========================================================

def _engine_confidence(result, name):
    if name == "rule":
        bull = int(getattr(result, "bull", 0) or 0)
        bear = int(getattr(result, "bear", 0) or 0)
        total = bull + bear

        return (
            min(1.0, abs(bull - bear) / total)
            if total else 0.0
        )

    try:
        value = float(
            getattr(result, "confidence", 0) or 0
        )

        if value > 1:
            value /= 100

        return max(0.0, min(1.0, value))

    except (TypeError, ValueError):
        return 0.0


# =========================================================
# HYBRID ENGINE: 10 ENGINE VOTING
# =========================================================

def analyze_hybrid(
    asset,
    period,
    candles,
    confidence_threshold=0.55,
    min_agreement=3,
):
    results = {}
    errors = {}

    for name, fn in ENGINE_FUNCTIONS.items():
        try:
            results[name] = fn(asset, period, candles)
        except Exception as exc:
            errors[name] = str(exc)

    votes = {
        "CALL": [],
        "PUT": [],
    }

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
            details[name] = {
                "action": "WAIT",
                "confidence": 0,
                "note": getattr(result, "note", ""),
                "required": (result.values or {}).get("required"),
                "available": (result.values or {}).get("available"),
            }
            continue

        ready += 1

        action = _action(result.action)
        confidence = _engine_confidence(result, name)

        if action not in ("CALL", "PUT"):
            action = "NEUTRAL"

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

        for reason in (
            getattr(result, "reasons", []) or []
        )[:2]:
            reasons.append(f"{name.upper()}: {reason}")

    calls = votes["CALL"]
    puts = votes["PUT"]

    if len(calls) > len(puts):
        direction = "CALL"
        agreeing = calls
    elif len(puts) > len(calls):
        direction = "PUT"
        agreeing = puts
    else:
        direction = "NEUTRAL"
        agreeing = []

    avg = (
        sum(x["confidence"] for x in agreeing) / len(agreeing)
        if agreeing else 0
    )

    agreement = len(agreeing) / ready if ready else 0

    combined = avg * 0.70 + agreement * 0.30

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
        note = (
            f"WAIT: {len(agreeing)}/{ready} agreement; "
            f"score {combined * 100:.1f}%"
        )

    else:
        note = (
            f"HYBRID {final_action}: "
            f"{len(agreeing)}/{ready}; "
            f"score {combined * 100:.1f}%"
        )

    for name, error in errors.items():
        reasons.append(f"{name.upper()} ERROR: {error}")

    base = next(
        (
            r for r in results.values()
            if getattr(r, "enough", False)
        ),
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
    summary = {}

    for name in ENGINE_FUNCTIONS:
        summary[name] = {
            "CALL": 0,
            "PUT": 0,
            "NEUTRAL": 0,
            "WAIT": 0,
            "ERROR": 0,
            "confidence": 0.0,
        }

    confidence_totals = {
        name: [] for name in ENGINE_FUNCTIONS
    }

    for row in rows:
        values = row.get("values") or {}
        votes = values.get("engine_votes") or {}

        for name in ENGINE_FUNCTIONS:
            vote = votes.get(name) or {}
            action = str(
                vote.get("action", "WAIT")
            ).upper()

            if action not in summary[name]:
                action = "WAIT"

            summary[name][action] += 1

            confidence = _number(
                vote.get("confidence")
            )

            if confidence is not None:
                confidence_totals[name].append(confidence)

    for name in ENGINE_FUNCTIONS:
        values = confidence_totals[name]

        if values:
            summary[name]["confidence"] = round(
                sum(values) / len(values), 1
            )

    return summary


# =========================================================
# MARKET FILTER
# =========================================================

def is_dead(candles, window=20):
    if len(candles) < window:
        return False

    return all(
        float(c[1]) == float(c[2])
        for c in candles[-window:]
    )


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

    fn = engines.get(engine, analyze_hybrid)

    try:
        pairs = store.series(
            min_candles=min_candles,
            periods=periods,
        )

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

    signals = []
    history = []
    errors = []
    vote_rows = []

    waiting = 0
    ready = 0
    dead = 0

    for asset, period in pairs:
        try:
            candles = store.load(
                asset,
                period,
                limit=5000,
            )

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

            result = fn(
                asset,
                period,
                candles,
            )

            values = result.values or {}

            # Preserve engine votes even when hybrid is WAIT.
            vote_rows.append({
                "asset": asset,
                "period": period,
                "values": values,
            })

            action = _action(result.action)

            if action not in ("CALL", "PUT"):
                action = "NEUTRAL"

            if not result.enough:
                waiting += 1

                signals.append({
                    "asset": asset,
                    "symbol": asset,
                    "period": period,
                    "label": PERIOD_LABEL.get(
                        period, str(period) + "s"
                    ),
                    "action": "WAIT",
                    "direction": "NEUTRAL",
                    "signal": "WAIT",
                    "display_signal": "WAIT",
                    "score": 0,
                    "bull": result.bull or 0,
                    "bear": result.bear or 0,
                    "regime": result.regime,
                    "confidence": 0,
                    "candles": candle_count,
                    "reasons": result.reasons or [],
                    "reason": result.note or "Waiting for candles",
                    "note": result.note,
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
                "label": PERIOD_LABEL.get(
                    period, str(period) + "s"
                ),
                "action": action,
                "direction": direction,
                "signal": direction,
                "display_signal": direction,
                "score": result.score,
                "bull": result.bull,
                "bear": result.bear,
                "regime": result.regime,
                "confidence": result.confidence,
                "candles": result.candles,
                "reasons": result.reasons or [],
                "reason": "; ".join(
                    map(str, result.reasons or [])
                ),
                "note": result.note,
                "values": values,
                "gate": None,
                "enough": True,
                **plan,
            })

        except Exception as exc:
            msg = f"{asset} {period}: {exc!r}"
            errors.append(msg)
            print("PAIR SCAN ERROR:", msg, flush=True)

    # CALL / PUT first, then confidence descending.
    signals.sort(
        key=lambda x: (
            x["action"] not in ("CALL", "PUT"),
            -float(x.get("confidence") or 0),
        )
    )

    call_count = sum(
        x["action"] == "CALL"
        for x in signals
    )

    put_count = sum(
        x["action"] == "PUT"
        for x in signals
    )

    signal_count = call_count + put_count

    engine_votes = aggregate_engine_votes(vote_rows)

    message = (
        "NO CANDLES IN DATABASE"
        if not pairs
        else "WAITING FOR SUFFICIENT CLOSED CANDLES"
        if ready == 0
        else f"SCAN COMPLETE: {ready} PAIRS ANALYZED"
    )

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
        "signal_count": signal_count,

        "engine_votes": engine_votes,

        "errors": errors[:20],
        "history": history[:100],
        "message": message,

        "gate": False,
        "gated_out": 0,

        "signals": signals[:top] if top else signals,
    }


# =========================================================
# CLI
# =========================================================

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "periods",
        nargs="?",
        default="60",
    )

    parser.add_argument(
        "--db",
        default="data/candles.db",
    )

    parser.add_argument(
        "--top",
        type=int,
        default=200,
    )

    parser.add_argument(
        "--engine",
        choices=list(ENGINE_FUNCTIONS) + [
            "hybrid",
            "discipline",
        ],
        default="hybrid",
    )

    parser.add_argument(
        "--all",
        action="store_true",
    )

    parser.add_argument(
        "--watch",
        action="store_true",
    )

    args = parser.parse_args()

    if not os.path.exists(args.db):
        raise SystemExit(
            "Candle database not found: " + args.db
        )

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

            print(
                json.dumps(
                    report,
                    indent=2,
                    default=str,
                ),
                flush=True,
            )

            if not args.watch:
                break

            time.sleep(15)

    except KeyboardInterrupt:
        print("Scanner stopped")

    finally:
        store.close()


if __name__ == "__main__":
    main()