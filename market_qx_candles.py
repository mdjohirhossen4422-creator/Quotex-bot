import json
import time
import logging
import urllib.request
import urllib.parse

log = logging.getLogger("MultiFeed")

BASE_URL = "https://otcfeed.com/v1/candles"

SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

def fetch_public_candles(symbol, limit=100):
    if symbol not in SYMBOLS:
        return {
            "ok": False,
            "signal": "WAIT",
            "reason": "No keyless public data for this pair"
        }

    params = urllib.parse.urlencode({
        "symbol": symbol,
        "tf": "1m",
        "limit": limit
    })

    url = BASE_URL + "?" + params

    request = urllib.request.Request(
        url,
        headers={"User-Agent": "QX-QUANT/1.0"}
    )

    try:
        with urllib.request.urlopen(
            request, timeout=15
        ) as response:
            data = json.loads(
                response.read().decode("utf-8")
            )

        if not data.get("ok"):
            return {
                "ok": False,
                "signal": "WAIT",
                "reason": "Public feed returned no data"
            }

        candles = []

        for c in data.get("candles", []):
            try:
                candles.append({
                    "timestamp": int(c["time"]),
                    "open": float(c["open"]),
                    "high": float(c["high"]),
                    "low": float(c["low"]),
                    "close": float(c["close"]),
                    "complete": bool(c.get("complete", False))
                })
            except (KeyError, ValueError, TypeError):
                continue

        return {
            "ok": True,
            "symbol": symbol,
            "candles": candles,
            "signal": "WAIT",
            "reason": "Feed connected; analysis not yet confirmed"
        }

    except Exception as exc:
        log.error("%s: %s", symbol, exc)

        return {
            "ok": False,
            "signal": "WAIT",
            "reason": str(exc)
        }
