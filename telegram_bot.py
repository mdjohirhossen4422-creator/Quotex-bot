#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX ULTRA AI - TELEGRAM NOTIFICATION

UP/DOWN signal notifications.
Signal only. No automatic trading.
"""

import os
import json
import time
import threading
import urllib.request
import urllib.parse
import urllib.error


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BOT_TOKEN = os.getenv(
    "TELEGRAM_BOT_TOKEN",
    ""
).strip()

CHAT_ID = os.getenv(
    "TELEGRAM_CHAT_ID",
    ""
).strip()

ENABLED = (
    os.getenv(
        "ENABLE_TELEGRAM",
        "false"
    ).strip().lower()
    in ("true", "1", "yes", "on")
)

API_TIMEOUT = int(
    os.getenv("TELEGRAM_TIMEOUT", "15")
)

MAX_HISTORY = 3000

_lock = threading.RLock()
_sent_signals = set()


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

def telegram_ready():
    return bool(
        ENABLED
        and BOT_TOKEN
        and CHAT_ID
    )


def _number(value, default=0.0):

    try:
        result = float(value)

        if result != result:
            return default

        return result

    except (TypeError, ValueError):
        return default


def _percentage(value):

    value = _number(value)

    if 0 <= value <= 1:
        value *= 100

    return round(
        max(0, min(100, value)),
        1
    )


def _safe_text(value, default="N/A"):

    if value is None:
        return default

    text = str(value).strip()

    return text if text else default


def _time_text(timestamp):

    try:

        timestamp = int(float(timestamp))

        if timestamp <= 0:
            return "Next candle"

        return time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.localtime(timestamp)
        )

    except (TypeError, ValueError, OverflowError):
        return "N/A"


def _get_agreement(signal):

    values = signal.get("values") or {}

    if not isinstance(values, dict):
        values = {}

    agreement = values.get(
        "agreement",
        signal.get("agreement", 0)
    )

    return _percentage(agreement)


def _get_votes(signal):

    values = signal.get("values") or {}

    if not isinstance(values, dict):
        values = {}

    votes = (
        values.get("engine_votes")
        or signal.get("engine_votes")
        or {}
    )

    if isinstance(votes, dict):
        return votes

    return {}


# --------------------------------------------------
# TELEGRAM API
# --------------------------------------------------

def send_message(message):

    if not telegram_ready():

        print(
            "TELEGRAM DISABLED OR CONFIG MISSING",
            flush=True
        )

        return False

    url = (
        "https://api.telegram.org/"
        f"bot{BOT_TOKEN}/sendMessage"
    )

    payload = urllib.parse.urlencode({

        "chat_id": CHAT_ID,

        "text": str(message),

        "disable_web_page_preview": "true"

    }).encode("utf-8")

    request = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Content-Type":
            "application/x-www-form-urlencoded",
            "User-Agent":
            "Quotex-Ultra-AI/1.0"
        },
        method="POST"
    )

    try:

        with urllib.request.urlopen(
            request,
            timeout=API_TIMEOUT
        ) as response:

            raw = response.read().decode(
                "utf-8",
                errors="replace"
            )

        result = json.loads(raw)

        if result.get("ok"):

            print(
                "TELEGRAM MESSAGE SENT",
                flush=True
            )

            return True

        print(
            "TELEGRAM API ERROR:",
            result.get("description", "Unknown error"),
            flush=True
        )

        return False

    except urllib.error.HTTPError as exc:

        try:
            details = exc.read().decode(
                "utf-8",
                errors="replace"
            )
        except Exception:
            details = str(exc)

        print(
            "TELEGRAM HTTP ERROR:",
            exc.code,
            details,
            flush=True
        )

        return False

    except Exception as exc:

        print(
            "TELEGRAM SEND ERROR:",
            repr(exc),
            flush=True
        )

        return False


# --------------------------------------------------
# SIGNAL MESSAGE
# --------------------------------------------------

def format_signal(signal):

    if not isinstance(signal, dict):
        raise TypeError("Signal must be a dictionary")

    asset = _safe_text(
        signal.get("asset")
        or signal.get("symbol"),
        "UNKNOWN"
    )

    period = int(
        _number(
            signal.get("period", 60),
            60
        )
    )

    action = str(
        signal.get("action", "NEUTRAL")
    ).upper()

    if action not in ("CALL", "PUT"):
        raise ValueError("Invalid signal direction")

    direction = (
        "UP ⬆️"
        if action == "CALL"
        else "DOWN ⬇️"
    )

    emoji = (
        "🟢"
        if action == "CALL"
        else "🔴"
    )

    confidence = _percentage(
        signal.get("confidence", 0)
    )

    agreement = _get_agreement(signal)

    entry_at = signal.get("entry_at", 0)
    expiry_at = signal.get("expiry_at", 0)

    entry_text = _time_text(entry_at)
    expiry_text = _time_text(expiry_at)

    timeframe = (
        f"{max(1, period // 60)}M"
        if period >= 60
        else f"{period}S"
    )

    score = _safe_text(
        signal.get("score", "N/A")
    )

    reasons = signal.get("reasons") or []

    if not isinstance(reasons, (list, tuple)):
        reasons = [str(reasons)]

    reasons_text = "\n".join(
        "• " + str(reason)
        for reason in reasons[:5]
    )

    if not reasons_text:
        reasons_text = "Technical analysis completed"

    votes = _get_votes(signal)

    votes_text = ""

    if votes:

        vote_lines = []

        for name, value in list(votes.items())[:10]:

            vote_lines.append(
                f"• {name}: {value}"
            )

        votes_text = (
            "\n🧠 ENGINE VOTES:\n"
            + "\n".join(vote_lines)
        )

    message = (
        "🤖 QUOTEX ULTRA AI SIGNAL\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{emoji} DIRECTION: {direction}\n"
        f"💹 PAIR: {asset}\n"
        f"⏱ TIMEFRAME: {timeframe}\n"
        f"🎯 CONFIDENCE SCORE: {confidence}%\n"
        f"📊 ENGINE AGREEMENT: {agreement}%\n"
        f"⚙️ ANALYSIS SCORE: {score}\n"
        f"🕒 ENTRY: {entry_text}\n"
        f"🏁 EXPIRY: {expiry_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📋 ANALYSIS:\n"
        f"{reasons_text}\n"
        f"{votes_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ SIGNAL ONLY — NO AUTO TRADING.\n"
        "Confidence is not a guaranteed win probability."
    )

    return message


# --------------------------------------------------
# SEND SIGNAL
# --------------------------------------------------

def send_signal(signal):

    if not telegram_ready():
        return False

    if not isinstance(signal, dict):
        return False

    action = str(
        signal.get("action", "NEUTRAL")
    ).upper()

    if action not in ("CALL", "PUT"):
        return False

    asset = str(
        signal.get("asset")
        or signal.get("symbol")
        or "UNKNOWN"
    )

    period = int(
        _number(
            signal.get("period", 60),
            60
        )
    )

    candle_time = int(
        _number(
            signal.get("entry_at")
            or signal.get("expiry_at")
            or signal.get("now")
            or time.time()
        )
    )

    key = (
        asset,
        period,
        action,
        candle_time
    )

    with _lock:

        if key in _sent_signals:
            return False

        _sent_signals.add(key)

        if len(_sent_signals) > MAX_HISTORY:

            # Keep the recent signal keys.
            _sent_signals.clear()
            _sent_signals.add(key)

    try:

        message = format_signal(signal)

        success = send_message(message)

        if not success:

            with _lock:
                _sent_signals.discard(key)

        return success

    except Exception as exc:

        with _lock:
            _sent_signals.discard(key)

        print(
            "SIGNAL FORMAT ERROR:",
            repr(exc),
            flush=True
        )

        return False


# --------------------------------------------------
# TEST MESSAGE
# --------------------------------------------------

def send_test():

    if not telegram_ready():

        print(
            "TELEGRAM TEST FAILED: "
            "Check environment variables",
            flush=True
        )

        return False

    message = (
        "🤖 QUOTEX ULTRA AI\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "✅ Telegram connection successful!\n"
        "📡 Notification system is ready.\n"
        "⏱ Live OTC M1 signal notifications enabled.\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "Signal-only system. No automatic trading."
    )

    return send_message(message)


# --------------------------------------------------
# STATUS
# --------------------------------------------------

def telegram_status():

    return {
        "enabled": ENABLED,
        "configured": bool(BOT_TOKEN and CHAT_ID),
        "ready": telegram_ready(),
        "sent_signal_count": len(_sent_signals)
    }