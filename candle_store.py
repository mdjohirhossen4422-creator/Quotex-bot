#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX OTC M1 CANDLE STORE
- MarketQX live tick feed
- M1 candle builder
- Historical candle backfill
- SQLite persistence
- Signal-only; no auto trading
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
import traceback
from pathlib import Path
from typing import Any

try:
    from market_qx_candles import MarketQX, CandleBuilder
    IMPORT_ERROR = None
except Exception as exc:
    MarketQX = None
    CandleBuilder = None
    IMPORT_ERROR = str(exc)


DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")
PERIODS = [60]
HISTORY_LIMIT = 500


def norm_ts(value):
    value = float(value)
    if value > 10_000_000_000:
        value /= 1000
    return int(value)


def parse_history_row(row):
    """
    Convert a history candle into:
    [timestamp, open, close, high, low]

    Dictionary rows are preferred because field names
    remove ambiguity in OHLC ordering.
    """
    try:
        if isinstance(row, dict):
            ts = row.get("timestamp", row.get("time", row.get("ts")))
            op = row.get("open")
            cl = row.get("close")
            hi = row.get("high")
            lo = row.get("low")

            if None in (ts, op, cl, hi, lo):
                return None

        elif isinstance(row, (list, tuple)) and len(row) >= 5:
            # Expected MarketQX format:
            # [timestamp, open, close, high, low]
            ts, op, cl, hi, lo = row[:5]

        else:
            return None

        ts = norm_ts(ts)
        op = float(op)
        cl = float(cl)
        hi = float(hi)
        lo = float(lo)

        if min(op, cl, hi, lo) <= 0:
            return None

        if hi < max(op, cl) or lo > min(op, cl):
            return None

        return [ts, op, cl, hi, lo]

    except (TypeError, ValueError, OverflowError):
        return None


class CandleStore:

    def __init__(self, path=DB_PATH):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)

        self.lock = threading.RLock()
        self.closed = False

        self.db = sqlite3.connect(
            self.path,
            check_same_thread=False,
            timeout=30
        )

        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=30000")

        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS candles (
            asset TEXT,
            period INTEGER,
            ts INTEGER,
            open REAL,
            close REAL,
            high REAL,
            low REAL,
            PRIMARY KEY(asset, period, ts)
        );

        CREATE INDEX IF NOT EXISTS idx_candles
        ON candles(asset, period, ts DESC);

        CREATE TABLE IF NOT EXISTS ticks (
            id INTEGER PRIMARY KEY,
            asset TEXT,
            ts INTEGER,
            price REAL,
            direction INTEGER
        );
        """)

        self.db.commit()

    def save_candle(self, asset, period, candle):
        try:
            row = parse_history_row(candle)
            if not row:
                return False

            ts, op, cl, hi, lo = row

            with self.lock:
                if self.closed:
                    return False

                self.db.execute("""
                    INSERT INTO candles
                    (asset, period, ts, open, close, high, low)
                    VALUES (?, ?, ?, ?, ?, ?, ?)

                    ON CONFLICT(asset, period, ts)
                    DO UPDATE SET
                        close=excluded.close,
                        high=MAX(candles.high, excluded.high),
                        low=MIN(candles.low, excluded.low)
                """, (
                    str(asset),
                    int(period),
                    ts,
                    op,
                    cl,
                    hi,
                    lo
                ))

                self.db.commit()

            return True

        except Exception:
            return False

    def save_history(self, asset, rows, period=60):
        saved = 0

        if not isinstance(rows, list):
            return 0

        for row in rows:
            if self.save_candle(asset, period, row):
                saved += 1

        return saved

    def add_tick(self, asset, ts, price, direction=0):
        try:
            ts = norm_ts(ts)
            price = float(price)

            if not asset or price <= 0:
                return

            with self.lock:
                if self.closed:
                    return

                self.db.execute("""
                    INSERT INTO ticks(asset, ts, price, direction)
                    VALUES (?, ?, ?, ?)
                """, (
                    str(asset),
                    ts,
                    price,
                    int(direction or 0)
                ))

                self.db.commit()

        except Exception:
            return

    def get_candles(self, asset, period=60, limit=500):
        with self.lock:
            if self.closed:
                return []

            rows = self.db.execute("""
                SELECT ts, open, close, high, low
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY ts DESC
                LIMIT ?
            """, (
                str(asset),
                int(period),
                max(1, int(limit))
            )).fetchall()

        rows.reverse()

        return [
            [int(t), float(o), float(c), float(h), float(l)]
            for t, o, c, h, l in rows
        ]

    def get(self, asset, period=60, limit=500):
        return self.get_candles(asset, period, limit)

    def load(self, asset, period=60, limit=500):
        return self.get_candles(asset, period, limit)

    def latest(self, asset, period=60):
        rows = self.get_candles(asset, period, 1)
        return rows[-1] if rows else None

    def get_assets(self):
        with self.lock:
            if self.closed:
                return []

            rows = self.db.execute("""
                SELECT DISTINCT asset
                FROM candles
                ORDER BY asset
            """).fetchall()

        return [row[0] for row in rows]

    @property
    def assets(self):
        return self.get_assets()

    def count(self, asset=None, period=60):
        with self.lock:
            if self.closed:
                return 0

            if asset:
                row = self.db.execute("""
                    SELECT COUNT(*)
                    FROM candles
                    WHERE asset=? AND period=?
                """, (asset, period)).fetchone()
            else:
                row = self.db.execute("""
                    SELECT COUNT(*)
                    FROM candles
                    WHERE period=?
                """, (period,)).fetchone()

        return int(row[0])

    def close(self):
        with self.lock:
            if not self.closed:
                self.db.commit()
                self.db.close()
                self.closed = True


class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=75,
        verbose=False,
        **kwargs
    ):

        if MarketQX is None:
            raise RuntimeError(
                "market_qx_candles import failed: " + str(IMPORT_ERROR)
            )

        self.periods = [60]
        self.store = store or CandleStore()
        self.owns_store = store is None

        self.lock = threading.RLock()
        self.closed = False
        self.connected = False
        self.error = None

        self.tick_count = 0
        self.saved_count = 0
        self.history_saved = 0
        self.history_requested = 0
        self.last_tick = 0

        self.builders = {}
        self.assets = []

        self.history_thread = None
        self.history_done = False

        self.qx = MarketQX(verbose=verbose)

        try:
            self.qx.connect(
                wait_instruments=float(wait_instruments)
            )

            instruments = getattr(
                self.qx,
                "instruments",
                {}
            ) or {}

            found = list(instruments.keys()) if isinstance(
                instruments, dict
            ) else []

            if not found:
                for item in instruments:
                    if isinstance(item, str):
                        found.append(item)

                    elif isinstance(item, (tuple, list)) and len(item) > 1:
                        found.append(str(item[1]))

                    elif isinstance(item, dict):
                        symbol = (
                            item.get("symbol")
                            or item.get("name")
                            or item.get("asset")
                        )

                        if symbol:
                            found.append(str(symbol))

            found = list(dict.fromkeys(
                x for x in found
                if "otc" in str(x).lower()
            ))

            if assets:
                lookup = {
                    x.lower(): x
                    for x in found
                }

                self.assets = [
                    lookup[x.lower()]
                    for x in assets
                    if str(x).lower() in lookup
                ] or found

            else:
                self.assets = found

            if not self.assets:
                raise RuntimeError(
                    "No OTC pairs found in MarketQX instrument list"
                )

            self.qx.on_tick(self._on_tick)

            # Subscribe to all OTC pairs.
            for asset in self.assets:
                self._builder(asset)
                self.qx.follow(asset, 60)

            self.connected = True

            print(
                "MARKETQX CONNECTED:",
                len(self.assets),
                "OTC pairs",
                flush=True
            )

            # Start history loading separately so the live feed
            # does not have to wait for all history responses.
            self.history_thread = threading.Thread(
                target=self._history_worker,
                daemon=True,
                name="marketqx-history"
            )

            self.history_thread.start()

        except Exception:
            try:
                self.qx.close()
            except Exception:
                pass

            if self.owns_store:
                self.store.close()

            raise

    def _builder(self, asset):
        builder = CandleBuilder(
            period=60,
            on_closed=lambda candle, a=asset:
                self._closed_candle(a, candle)
        )

        self.builders[asset] = builder
        return builder

    def _closed_candle(self, asset, candle):
        if self.store.save_candle(asset, 60, candle):
            with self.lock:
                self.saved_count += 1

    def _on_tick(self, asset, ts, price, direction=0, *extra):
        try:
            asset = str(asset).strip()

            if "otc" not in asset.lower():
                return

            ts = norm_ts(ts)
            price = float(price)

            if price <= 0:
                return

            self.store.add_tick(
                asset,
                ts,
                price,
                direction
            )

            with self.lock:
                if asset not in self.assets:
                    self.assets.append(asset)

                self.tick_count += 1
                self.last_tick = ts

                builder = self.builders.get(asset)

                if builder is None:
                    builder = self._builder(asset)

            builder.add(ts, price)

        except Exception as exc:
            self.error = str(exc)

    def _import_available_history(self):
        """
        Import history responses received by MarketQX.
        """
        history = getattr(self.qx, "history", {}) or {}

        if not isinstance(history, dict):
            return 0

        total = 0

        for asset, payload in list(history.items()):
            if isinstance(payload, dict):
                rows = (
                    payload.get("candles")
                    or payload.get("history")
                    or []
                )
            else:
                rows = payload

            if not isinstance(rows, list):
                continue

            saved = self.store.save_history(
                asset,
                rows,
                period=60
            )

            total += saved

        if total:
            with self.lock:
                self.history_saved += total

            print(
                "MARKETQX HISTORY SAVED:",
                total,
                "candles",
                flush=True
            )

        return total

    def _history_worker(self):
        """
        Request historical M1 data for every OTC pair.
        Then periodically import any responses that arrive.
        """

        print(
            "MARKETQX HISTORY START:",
            len(self.assets),
            "pairs",
            flush=True
        )

        try:
            for index, asset in enumerate(list(self.assets), start=1):

                if self.closed:
                    return

                try:
                    self.qx.load_history(
                        asset,
                        period=60,
                        offset=0
                    )

                    with self.lock:
                        self.history_requested += 1

                except Exception as exc:
                    print(
                        "HISTORY REQUEST ERROR:",
                        asset,
                        repr(exc),
                        flush=True
                    )

                # Avoid flooding the feed with requests.
                time.sleep(0.20)

                # Import any responses received so far.
                if index % 5 == 0:
                    self._import_available_history()

            # Allow delayed server responses to arrive.
            for _ in range(20):
                if self.closed:
                    return

                self._import_available_history()
                time.sleep(1)

            self._import_available_history()

            self.history_done = True

            print(
                "MARKETQX HISTORY FINISHED:",
                "requested=",
                self.history_requested,
                "saved=",
                self.history_saved,
                flush=True
            )

        except Exception as exc:
            self.error = "History worker: " + str(exc)
            traceback.print_exc()

    def status(self):
        alive = bool(
            self.connected
            and not self.closed
            and getattr(self.qx, "connected", False)
        )

        return {
            "connected": alive,
            "connection": (
                "CONNECTED" if alive else "DISCONNECTED"
            ),
            "pairs": len(self.assets),
            "assets": list(self.assets),
            "ticks": self.tick_count,
            "candles": self.saved_count,
            "history_saved": self.history_saved,
            "history_requested": self.history_requested,
            "history_done": self.history_done,
            "last_tick": self.last_tick,
            "tick_age": (
                max(0, int(time.time()) - self.last_tick)
                if self.last_tick else None
            ),
            "error": self.error,
            "timeframe": "M1",
            "timeframes": ["M1"]
        }

    def close(self):
        if self.closed:
            return

        self.closed = True
        self.connected = False

        try:
            self.qx.close()
        except Exception:
            pass

        if self.owns_store:
            self.store.close()