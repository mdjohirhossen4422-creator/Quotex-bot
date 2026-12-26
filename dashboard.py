def get_signal(symbol):
    # Only fresh live data is accepted
    candles = candle_store.get_candles(
        symbol,
        limit=100,
        completed_only=True
    )

    if not candles:
        return {
            "signal": "WAIT",
            "reason": "Live data unavailable"
        }

    latest = candles[-1]

    # Reject stale candles (older than 90 seconds)
    now = time.time()
    candle_time = float(latest["timestamp"])

    if now - candle_time > 90:
        return {
            "signal": "WAIT",
            "reason": "Live data is stale"
        }

    result = analyze_pair(candles)

    if result.get("signal") not in ("UP", "DOWN"):
        return {
            "signal": "WAIT",
            "reason": "Weak confirmation"
        }

    return result
