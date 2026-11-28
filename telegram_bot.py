#!/usr/bin/env python3
"""Telegram notification module for Quotex AI Scanner."""

import os
import json
import time
import threading
import urllib.request
import urllib.parse


BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
ENABLED = os.getenv("ENABLE_TELEGRAM", "false").lower() == "true"

_lock = threading.Lock()
_sent_signals = set()
MAX_HISTORY = 2000


def telegram_ready():
    return bool(ENABLED and BOT_TOKEN and CHAT_ID)


def send_message(message):
    if not telegram_ready():
        print("TELEGRAM DISABLED OR CONFIG MISSING", flush=True)
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    payload = urllib.parse.urlencode({
        "chat_id": CHAT_ID,
        "text": str(message),
        "disable_web_page_preview": "true",
    }).encode()

    request = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            result = json.loads(response.read().decode())

        if result.get("ok"):
            return True

        print("TELEGRAM API ERROR:", result.get("description"), flush=True)
        return False

    except Exception as exc:
        print("TELEGRAM SEND ERROR:", repr(exc), flush=True)
        return False


def send_signal(signal):
    if not telegram_ready():
        return False

    asset = str(signal.get("asset", signal.get("symbol", "UNKNOWN")))
    period = int(signal.get("period", 60))
    action = str(signal.get("action", "NEUTRAL")).upper()

    if action not in ("CALL", "PUT"):
        return False

    candle_time = int(signal.get("entry_at", signal.get("expiry_at", 0)) or 0)

    if not candle_time:
        candle_time = int(signal.get("now", time.time()))

    key = (asset, period, action, candle_time)

    with _lock:
        if key in _sent_signals:
            return False

        _sent_signals.add(key)

        if len(_sent_signals) > MAX_HISTORY:
            _sent_signals.clear()
            _sent_signals.add(key)

    confidence = float(signal.get("confidence", 0) or 0)
    if confidence <= 1:
        confidence *= 100

    confidence = max(0, min(100, confidence))

    entry_at = int(signal.get("entry_at", 0) or 0)
    expiry_at = int(signal.get("expiry_at", 0) or 0)

    entry_text = (
        time.strftime("%H:%M:%S", time.localtime(entry_at))
        if entry_at else "Next candle"
    )

    expiry_text = (
        time.strftime("%H:%M:%S", time.localtime(expiry_at))
        if expiry_at else "N/A"
    )

    reasons = signal.get("reasons", [])
    reasons_text = "\n".join(
        "• " + str(reason) for reason in reasons[:5]
    ) or "Technical analysis completed"

    emoji = "🟢" if action == "CALL" else "🔴"
    direction = "UP ⬆️" if action == "CALL" else "DOWN ⬇️"

    message = (
        "🤖 QUOTEX AI HYBRID SIGNAL\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{emoji} SIGNAL: {action} ({direction})\n"
        f"💹 PAIR: {asset}\n"
        f"⏱ TIMEFRAME: M{period // 60}\n"
        f"🎯 CONFIDENCE SCORE: {confidence:.1f}%\n"
        f"📊 STRENGTH: {signal.get('score', 0)}\n"
        f"🕒 ENTRY: {entry_text}\n"
        f"🏁 EXPIRY: {expiry_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "🧠 AI ANALYSIS:\n"
        f"{reasons_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Analysis only. Not a guaranteed result."
    )

    success = send_message(message)

    if not success:
        with _lock:
            _sent_signals.discard(key)

    return success


def send_test():
    return send_message(
        "🤖 QUOTEX AI BOT\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "✅ Telegram connection successful!\n"
        "Your AI signal notification system is ready."
    )