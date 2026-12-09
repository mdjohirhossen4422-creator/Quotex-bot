#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Quotex OTC weighted AI-style hybrid scanner.
Signal-only: no broker login, no automatic trading, no guaranteed outcomes.
Candle format: [timestamp, open, close, high, low]
Only CLOSED candles are used for analysis.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import time

from candle_store import CandleStore, PERIODS
from analysis import (
    Analysis, analyze, analyze_smart, analyze_ensemble, analyze_pa,
    analyze_discipline,
)
from payout import DEFAULT_PAYOUT

PERIOD_LABEL = {60: "M1"}

CORE_WEIGHTS = {
    "smart": 1.25,
    "ensemble": 1.25,
    "pa": 1.25,
    "rule": 1.00,
}
ENGINE_NAMES = list(CORE_WEIGHTS) + ["ai_sensor", "discipline"]


def parse_periods(spec):
    if not spec or str(spec).strip().lower() == "all":
        return list(PERIODS)
    try:
        return [int(x.strip()) for x in str(spec).split(",") if x.strip()] or list(PERIODS)
    except ValueError as exc:
        raise SystemExit("Invalid period list") from exc


def _action(value):
    value = str(value or "").upper().strip()
    return {"UP": "CALL", "BUY": "CALL", "DOWN": "PUT", "SELL": "PUT"}.get(value, value)


def _num(value):
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def _closed_candles(rows, period, now=None):
    """
    Exclude a candle until its full timeframe has elapsed.
    Candle timestamps are expected to be Unix seconds.
    """
    now = time.time() if now is None else float(now)
    period = max(1, int(period))
    closed = []

    for row in rows:
        if len(row) < 5:
            continue

        ts = _num(row[0])
        if ts is None:
            continue

        # Keep only candles whose closing time has passed.
        if ts + period <= now:
            closed.append(row)

    return closed


def _candles(rows):
    o, c, h, l = [], [], [], []
    for row in rows:
        if len(row) < 5:
            raise ValueError("Expected candle [timestamp, open, close, high, low]")
        ts, op, cl, hi, lo = (_num(x) for x in row[:5])
        if None in (ts, op, cl, hi, lo):
            raise ValueError("Invalid candle value")
        if hi < max(op, cl) or lo > min(op, cl) or hi < lo:
            raise ValueError("Invalid OHLC values")
        o.append(op)
        c.append(cl)
        h.append(hi)
        l.append(lo)
    return o, c, h, l


def _ema(values, period):
    if len(values) < period:
        return None
    k = 2.0 / (period + 1)
    value = sum(values[:period]) / period
    for x in values[period:]:
        value = x * k + value * (1.0 - k)
    return value


def _rsi(values, period=14):
    if len(values) <= period:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(x, 0.0) for x in changes]
    losses = [max(-x, 0.0) for x in changes]
    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period
    if al == 0:
        return 100.0 if ag else 50.0
    return 100.0 - 100.0 / (1.0 + ag / al)


def entry_plan(period, last_time, now, expiry_candles=1):
    period = max(1, int(period))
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


def _result(asset, period, candles, engine, score, reasons, values):
    action = "CALL" if score >= 2.0 else "PUT" if score <= -2.0 else "NEUTRAL"
    strength = min(1.0, abs(float(score)) / 5.0)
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
        note=f"{engine}: strength {strength:.2f}",
        engine=engine,
        confidence=strength,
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


def analyze_ai_sensor(asset, period, candles):
    """Confirmation sensor; not an independently weighted core vote."""
    if len(candles) < 25:
        return _wait(asset, period, candles, "ai_sensor", 25)

    o, c, h, l = _candles(candles)
    score, reasons = 0.0, []

    e9, e21 = _ema(c, 9), _ema(c, 21)

    if e9 > e21:
        score += 1.5
        reasons.append("EMA9/21 bullish")
    elif e9 < e21:
        score -= 1.5
        reasons.append("EMA9/21 bearish")

    momentum = c[-1] - c[-6]
    if momentum > 0:
        score += 1
        reasons.append("positive 5-candle momentum")
    elif momentum < 0:
        score -= 1
        reasons.append("negative 5-candle momentum")

    rv = _rsi(c)
    if rv is not None:
        if 52 <= rv <= 70:
            score += 1
            reasons.append("RSI bullish zone")
        elif 30 <= rv <= 48:
            score -= 1
            reasons.append("RSI bearish zone")

    span = h[-1] - l[-1]
    body = c[-1] - o[-1]
    body_strength = abs(body) / span if span > 0 else 0.0

    if body_strength >= 0.55 and body:
        score += 1 if body > 0 else -1
        reasons.append("strong candle body")

    if c[-1] > max(h[-6:-1]):
        score += 0.5
        reasons.append("recent high breakout")
    elif c[-1] < min(l[-6:-1]):
        score -= 0.5
        reasons.append("recent low breakdown")

    return _result(
        asset, period, candles, "ai_sensor", score, reasons,
        {
            "ema9": e9,
            "ema21": e21,
            "rsi": rv,
            "momentum": momentum,
            "body_strength": body_strength,
        },
    )


def _confidence(result, name):
    value = _num(getattr(result, "confidence", None))
    if value is not None:
        if value > 1:
            value /= 100.0
        return max(0.0, min(1.0, value))

    bull = max(0, int(getattr(result, "bull", 0) or 0))
    bear = max(0, int(getattr(result, "bear", 0) or 0))
    total = bull + bear
    return min(1.0, abs(bull - bear) / total) if total else 0.0


def analyze_hybrid(asset, period, candles, confidence_threshold=0.58,
                   min_agreement=2):
    """Weighted consensus of four distinct analysis families."""
    functions = {
        "smart": analyze_smart,
        "ensemble": analyze_ensemble,
        "pa": analyze_pa,
        "rule": analyze,
    }

    results, errors, details = {}, {}, {}

    for name, fn in functions.items():
        try:
            results[name] = fn(asset, period, candles)
        except Exception as exc:
            errors[name] = str(exc)

    call_weight = put_weight = ready_weight = 0.0
    call_count = put_count = ready_count = 0
    reasons = []

    for name, weight in CORE_WEIGHTS.items():
        result = results.get(name)

        if result is None:
            details[name] = {
                "action": "ERROR",
                "confidence": 0,
                "note": errors.get(name, "unavailable"),
            }
            continue

        if not getattr(result, "enough", False):
            vals = getattr(result, "values", {}) or {}
            details[name] = {
                "action": "WAIT",
                "confidence": 0,
                "note": getattr(result, "note", ""),
                "required": vals.get("required"),
                "available": vals.get("available"),
            }
            continue

        ready_count += 1
        ready_weight += weight

        action = _action(getattr(result, "action", "NEUTRAL"))
        conf = _confidence(result, name)

        details[name] = {
            "action": action,
            "confidence": round(conf * 100, 1),
            "weight": weight,
            "note": getattr(result, "note", ""),
        }

        if action == "CALL":
            call_count += 1
            call_weight += weight * max(conf, 0.35)
        elif action == "PUT":
            put_count += 1
            put_weight += weight * max(conf, 0.35)

        for reason in (getattr(result, "reasons", []) or [])[:2]:
            reasons.append(f"{name.upper()}: {reason}")

    try:
        sensor = analyze_ai_sensor(asset, period, candles)
        sensor_action = _action(sensor.action) if sensor.enough else "WAIT"
        sensor_conf = _confidence(sensor, "ai_sensor") if sensor.enough else 0.0

        details["ai_sensor"] = {
            "action": sensor_action,
            "confidence": round(sensor_conf * 100, 1),
            "role": "confirmation",
            "note": sensor.note,
        }
    except Exception as exc:
        sensor_action = "ERROR"
        details["ai_sensor"] = {
            "action": "ERROR",
            "confidence": 0,
            "note": str(exc),
        }

    try:
        audit = analyze_discipline(asset, period, candles)
        details["discipline"] = {
            "action": _action(audit.action) if audit.enough else "WAIT",
            "confidence": round(_confidence(audit, "discipline") * 100, 1),
            "role": "quality_audit",
            "note": audit.note,
        }
    except Exception as exc:
        details["discipline"] = {
            "action": "ERROR",
            "confidence": 0,
            "role": "quality_audit",
            "note": str(exc),
        }

    if call_weight > put_weight:
        direction = "CALL"
        winning_weight, losing_weight = call_weight, put_weight
        agreeing = call_count
    elif put_weight > call_weight:
        direction = "PUT"
        winning_weight, losing_weight = put_weight, call_weight
        agreeing = put_count
    else:
        direction = "NEUTRAL"
        winning_weight = losing_weight = 0.0
        agreeing = 0

    dominance = winning_weight / max(0.0001, winning_weight + losing_weight)
    coverage = ready_weight / sum(CORE_WEIGHTS.values())
    score = dominance * coverage

    sensor_conflict = (
        sensor_action in ("CALL", "PUT")
        and direction in ("CALL", "PUT")
        and sensor_action != direction
    )

    threshold = confidence_threshold + (0.07 if sensor_conflict else 0.0)
    final_action = "NEUTRAL"

    if (
        ready_count >= 3
        and agreeing >= min_agreement
        and score >= threshold
        and direction != "NEUTRAL"
    ):
        final_action = direction

    if sensor_action == direction and direction in ("CALL", "PUT"):
        reasons.append("AI SENSOR confirms core direction")
    elif sensor_conflict:
        reasons.append("AI SENSOR conflicts: stricter threshold applied")

    if final_action != "NEUTRAL":
        note = (
            f"HYBRID {final_action}: {agreeing}/{ready_count} core engines; "
            f"weighted score {score * 100:.1f}%"
        )
    else:
        note = (
            f"WAIT: {agreeing}/{ready_count} core agreement; "
            f"weighted score {score * 100:.1f}%"
        )

    base = next(
        (x for x in results.values() if getattr(x, "enough", False)),
        None,
    )

    return Analysis(
        asset=asset,
        period=period,
        candles=len(candles),
        enough=ready_count >= 3,
        action=final_action,
        score=round(score * 100),
        bull=call_count,
        bear=put_count,
        reasons=reasons,
        values={
            "engine_votes": details,
            "call_votes": call_count,
            "put_votes": put_count,
            "ready_engines": ready_count,
            "total_engines": len(CORE_WEIGHTS),
            "agreement": round(agreeing / ready_count * 100, 1) if ready_count else 0,
            "confidence_score": round(score * 100, 1),
            "sensor_conflict": sensor_conflict,
            "threshold": threshold * 100,
        },
        note=note,
        engine="hybrid",
        confidence=max(0.0, min(1.0, score)),
        regime=getattr(base, "regime", "") if base else "",
    )


def aggregate_engine_votes(rows):
    summary = {
        name: {
            "CALL": 0, "PUT": 0, "NEUTRAL": 0,
            "WAIT": 0, "ERROR": 0, "confidence": 0.0,
        }
        for name in ENGINE_NAMES
    }

    confs = {name: [] for name in ENGINE_NAMES}

    for row in rows:
        votes = (row.get("values") or {}).get("engine_votes") or {}

        for name in ENGINE_NAMES:
            vote = votes.get(name) or {}
            action = str(vote.get("action", "WAIT")).upper()

            if action not in summary[name]:
                action = "WAIT"

            summary[name][action] += 1
            cv = _num(vote.get("confidence"))

            if cv is not None:
                confs[name].append(cv)

    for name, vals in confs.items():
        if vals:
            summary[name]["confidence"] = round(sum(vals) / len(vals), 1)

    return summary


def is_dead(candles, window=20):
    return (
        len(candles) >= window
        and all(float(x[1]) == float(x[2]) for x in candles[-window:])
    )


def scan_all(store, periods=None, engine="hybrid", top=200,
             include_neutral=True, min_candles=0, expiry_candles=1,
             skip_dead=False, gate=False, gate_threshold=0.55,
             payout=DEFAULT_PAYOUT):

    periods = list(periods or PERIODS)

    engines = {
        "hybrid": analyze_hybrid,
        "rule": analyze,
        "smart": analyze_smart,
        "ensemble": analyze_ensemble,
        "pa": analyze_pa,
        "ai_sensor": analyze_ai_sensor,
        "discipline": analyze_discipline,
    }

    fn = engines.get(engine, analyze_hybrid)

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
    signals, errors, vote_rows, history = [], [], [], []
    ready = waiting = dead = 0

    for asset, period in pairs:
        try:
            raw_candles = store.load(asset, period, limit=1000)

            # Critical stability rule: never analyze an unfinished candle.
            candles = _closed_candles(raw_candles, period, now)

            count = len(candles)
            history.append({
                "asset": asset,
                "period": period,
                "candles": count,
                "raw_candles": len(raw_candles),
            })

            if not candles:
                waiting += 1
                continue

            if skip_dead and is_dead(candles):
                dead += 1
                continue

            result = fn(asset, period, candles)
            values = getattr(result, "values", {}) or {}

            vote_rows.append({
                "asset": asset,
                "period": period,
                "values": values,
            })

            action = _action(getattr(result, "action", "NEUTRAL"))

            if action not in ("CALL", "PUT"):
                action = "NEUTRAL"

            enough = bool(getattr(result, "enough", False))

            if enough:
                ready += 1
            else:
                waiting += 1

            if action == "NEUTRAL" and not include_neutral:
                continue

            if enough:
                plan = entry_plan(
                    period,
                    int(candles[-1][0]),
                    now,
                    expiry_candles,
                )
            else:
                plan = {
                    "entry_at": None,
                    "expiry_at": None,
                    "entry_in": None,
                    "expires_in": None,
                    "expiry_candles": expiry_candles,
                }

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
                "candles": getattr(result, "candles", count),
                "reasons": getattr(result, "reasons", []) or [],
                "reason": "; ".join(
                    map(str, getattr(result, "reasons", []) or [])
                ),
                "note": getattr(result, "note", ""),
                "values": values,
                "gate": None,
                "enough": enough,
                **plan,
            })

        except Exception as exc:
            msg = f"{asset} {period}: {exc!r}"
            errors.append(msg)
            print("PAIR SCAN ERROR:", msg, flush=True)

    signals.sort(
        key=lambda x: (
            x["action"] not in ("CALL", "PUT"),
            -float(x.get("confidence") or 0),
        )
    )

    calls = sum(x["action"] == "CALL" for x in signals)
    puts = sum(x["action"] == "PUT" for x in signals)

    return {
        "engine": engine,
        "periods": periods,
        "now": int(now),
        "scanned": len(pairs),
        "ready": ready,
        "waiting": waiting,
        "dead": dead,
        "call_count": calls,
        "put_count": puts,
        "signal_count": calls + puts,
        "engine_votes": aggregate_engine_votes(vote_rows),
        "errors": errors[:20],
        "history": history[:100],
        "message": (
            "NO CANDLES IN DATABASE" if not pairs
            else "WAITING FOR CLOSED CANDLES" if ready == 0
            else f"SCAN COMPLETE: {ready} PAIRS ANALYZED"
        ),
        "gate": False,
        "gated_out": 0,
        "signals": signals[:top] if top else signals,
    }


def main():
    ap = argparse.ArgumentParser(
        description="Quotex OTC weighted hybrid signal scanner"
    )
    ap.add_argument("periods", nargs="?", default="60")
    ap.add_argument(
        "--db",
        default=os.environ.get("CANDLE_DB", "data/candles.db"),
    )
    ap.add_argument("--top", type=int, default=200)
    ap.add_argument(
        "--engine",
        choices=ENGINE_NAMES + ["hybrid"],
        default="hybrid",
    )
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--watch", action="store_true")
    args = ap.parse_args()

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