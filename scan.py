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

    average_confidence = (
        sum(v["confidence"] for v in agreeing) / len(agreeing)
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
        (r for r in results.values() if getattr(r, "enough", False)),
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

            result = fn(asset, period, candles)
            values = result.values or {}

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
                    "label": PERIOD_LABEL.get(period, str(period) + "s"),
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
                "label": PERIOD_LABEL.get(period, str(period) + "s"),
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
                "reason": "; ".join(map(str, result.reasons or [])),
                "note": result.note,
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
            else "WAITING FOR SUFFICIENT CLOSED CANDLES" if ready == 0
            else f"SCAN COMPLETE: {ready} PAIRS ANALYZED"
        ),
        "gate": False,
        "gated_out": 0,
        "signals": signals[:top] if top else signals,
    }


# =========================================================
# CLI
# =========================================================

def main():
    parser = argparse.ArgumentParser()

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

            print(
                json.dumps(report, indent=2, default=str),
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