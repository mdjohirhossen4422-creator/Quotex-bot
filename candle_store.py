#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX ULTRA AI PRO
Multi-timeframe live OTC candle storage.
Signal-only. No auto trading.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Iterable

try:
    from market_qx_candles import MarketQX, CandleBuilder
except Exception as exc:
    MarketQX = None
    CandleBuilder = None
    _MARKET_IMPORT_ERROR = str(exc)
else:
    _MARKET_IMPORT_ERROR = None


DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")

PERIODS = [60, 300, 900]

TIMEFRAMES = [
    (60, "M1"),
    (300, "M5"),
    (900, "M15"),
]

DEFAULT_LIMIT = 500


def _normalise_ts(value: Any) -> int:
    ts = float(value)
    if ts > 10_000_000_000:
        ts /= 1000
    return int(ts)


class CandleStore:

    def __init__(self, path=DB_PATH):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)

        self._lock = threading.RLock()
        self._closed = False

        self._conn = sqlite3.connect(
            self.path,
            check_same_thread=False,
            timeout=30
        )

        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=30000")

        self._conn.executescript("""
        CREATE TABLE IF NOT EXISTS candles (
            asset TEXT NOT NULL,
            period INTEGER NOT NULL,
            ts INTEGER NOT NULL,
            open REAL NOT NULL,
            close REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            PRIMARY KEY(asset, period, ts)
        );

        CREATE INDEX IF NOT EXISTS idx_candles
        ON candles(asset, period, ts DESC);

        CREATE TABLE IF NOT EXISTS ticks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset TEXT NOT NULL,
            ts INTEGER NOT NULL,
            price REAL NOT NULL,
            direction INTEGER DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_ticks
        ON ticks(asset, ts DESC);
        """)

        self._conn.commit()

    def save_candle(self, asset, period, candle):

        row = list(candle)

        if len(row) < 5:
            return

        try:
            ts, op, cl, hi, lo = row[:5]

            asset = str(asset).strip()

            if not asset:
                return

            values = (
                asset,
                int(period),
                _normalise_ts(ts),
                float(op),
                float(cl),
                float(hi),
                float(lo)
            )

            if min(values[3:]) <= 0:
                return

            if values[5] < values[6]:
                return

            with self._lock:
                if self._closed:
                    return

                self._conn.execute("""
                INSERT INTO candles
                (asset, period, ts, open, close, high, low)
                VALUES (?, ?, ?, ?, ?, ?, ?)

                ON CONFLICT(asset, period, ts)
                DO UPDATE SET
                    close=excluded.close,
                    high=MAX(candles.high, excluded.high),
                    low=MIN(candles.low, excluded.low)
                """, values)

                self._conn.commit()

        except (ValueError, TypeError, OverflowError):
            return

    def add_tick(self, asset, ts, price, direction=0):

        try:
            asset = str(asset).strip()
            ts = _normalise_ts(ts)
            price = float(price)
            direction = int(direction or 0)
        except (ValueError, TypeError, OverflowError):
            return

        if not asset or price <= 0:
            return

        with self._lock:
            if self._closed:
                return

            self._conn.execute("""
            INSERT INTO ticks(asset, ts, price, direction)
            VALUES (?, ?, ?, ?)
            """, (asset, ts, price, direction))

            self._conn.commit()

    def get_candles(self, asset, period=60, limit=DEFAULT_LIMIT):

        with self._lock:
            if self._closed:
                return []

            rows = self._conn.execute("""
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
            [
                int(r[0]),
                float(r[1]),
                float(r[2]),
                float(r[3]),
                float(r[4])
            ]
            for r in rows
        ]

    def get(self, asset, period=60, limit=DEFAULT_LIMIT):
        return self.get_candles(asset, period, limit)

    def load(self, asset, period=60, limit=DEFAULT_LIMIT):
        return self.get_candles(asset, period, limit)

    def latest(self, asset, period=60):
        rows = self.get_candles(asset, period, 1)
        return rows[-1] if rows else None

    def get_assets(self):

        with self._lock:
            if self._closed:
                return []

            rows = self._conn.execute("""
            SELECT DISTINCT asset
            FROM candles
            ORDER BY asset
            """).fetchall()

        return [r[0] for r in rows]

    @property
    def assets(self):
        return self.get_assets()

    def count(self, asset=None, period=60):

        with self._lock:
            if self._closed:
                return 0

            if asset:
                row = self._conn.execute("""
                SELECT COUNT(*) FROM candles
                WHERE asset=? AND period=?
                """, (str(asset), int(period))).fetchone()
            else:
                row = self._conn.execute("""
                SELECT COUNT(*) FROM candles
                WHERE period=?
                """, (int(period),)).fetchone()

        return int(row[0] or 0)

    @property
    def total(self):
        return self.count()

    def close(self):

        with self._lock:
            if self._closed:
                return

            self._conn.commit()
            self._conn.close()
            self._closed = True


class MultiFeed:
    """
    MarketQX live OTC feed.
    Builds M1, M5 and M15 candles from the same live ticks.
    """

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=75,
        verbose=False,
        **kwargs
    ):

        if MarketQX is None or CandleBuilder is None:
            raise RuntimeError(
                "MarketQX import failed: "
                + str(_MARKET_IMPORT_ERROR)
            )

        self.periods = sorted(set(
            int(p) for p in (periods or PERIODS) if int(p) > 0
        ))

        if not self.periods:
            self.periods = [60]

        self.period = 60 if 60 in self.periods else self.periods[0]

        self.store = store or CandleStore()
        self._owns_store = store is None

        self.verbose = bool(verbose)

        self._lock = threading.RLock()
        self._closed = False
        self._connected = False

        self._error = None
        self._last_tick = 0
        self._tick_count = 0
        self._saved_count = 0

        self._builders = {}
        self._requested_assets = list(assets) if assets else None

        self.assets = []

        self.qx = None

        try:
            self.qx = MarketQX(verbose=self.verbose)

            self.qx.connect(
                wait_instruments=float(wait_instruments)
            )

            instruments = getattr(
                self.qx, "instruments", {}
            ) or {}

            if isinstance(instruments, dict):
                discovered = list(instruments.keys())
            else:
                discovered = []

                for item in instruments:
                    if isinstance(item, str):
                        discovered.append(item)
                    elif isinstance(item, (list, tuple)) and len(item) > 1:
                        discovered.append(str(item[1]))
                    elif isinstance(item, dict):
                        symbol = (
                            item.get("symbol")
                            or item.get("name")
                            or item.get("asset")
                        )
                        if symbol:
                            discovered.append(str(symbol))

            discovered = list(dict.fromkeys(
                str(x).strip()
                for x in discovered
                if x and (
                    "_otc" in str(x).lower()
                    or "otc" in str(x).lower()
                )
            ))

            if self._requested_assets:
                available = {x.lower(): x for x in discovered}

                selected = [
                    available[a.lower()]
                    for a in self._requested_assets
                    if str(a).lower() in available
                ]

                self.assets = selected or discovered
            else:
                self.assets = discovered

            if not self.assets:
                raise RuntimeError(
                    "No OTC pairs found in MarketQX instrument list"
                )

            # Register callback before subscribing.
            self.qx.on_tick(self._on_tick)

            # Create a builder for every asset and timeframe.
            for asset in self.assets:
                for period in self.periods:

                    self._builders[(asset, period)] = CandleBuilder(
                        period=period,
                        on_closed=lambda candle, a=asset, p=period:
                            self._save_closed(a, p, candle)
                    )

                # One live subscription per asset.
                self.qx.follow(asset, 60)

            self._connected = True

            if self.verbose:
                print(
                    "ULTRA FEED CONNECTED:",
                    len(self.assets),
                    "OTC PAIRS",
                    "TIMEFRAMES:",
                    self.periods,
                    flush=True
                )

        except Exception as exc:

            self._error = str(exc)

            try:
                if self.qx:
                    self.qx.close()
            except Exception:
                pass

            if self._owns_store:
                self.store.close()

            raise

    def _save_closed(self, asset, period, candle):

        try:
            self.store.save_candle(
                asset,
                period,
                candle
            )

            with self._lock:
                self._saved_count += 1

            if self.verbose:
                print(
                    "CANDLE SAVED:",
                    asset,
                    period,
                    candle[0],
                    flush=True
                )

        except Exception as exc:
            self._error = "CANDLE SAVE ERROR: " + str(exc)

    def _on_tick(self, asset, ts, price, direction=0, *extra):

        try:
            asset = str(asset).strip()

            timestamp = _normalise_ts(ts)
            value = float(price)

            if not asset or value <= 0:
                return

            if (
                "_otc" not in asset.lower()
                and "otc" not in asset.lower()
            ):
                return

            self.store.add_tick(
                asset,
                timestamp,
                value,
                direction
            )

            with self._lock:

                if asset not in self.assets:
                    self.assets.append(asset)

                self._last_tick = timestamp
                self._tick_count += 1

            # Create builders for newly discovered OTC pairs.
            for period in self.periods:

                key = (asset, period)

                with self._lock:
                    builder = self._builders.get(key)

                    if builder is None:
                        builder = CandleBuilder(
                            period=period,
                            on_closed=lambda candle, a=asset, p=period:
                                self._save_closed(a, p, candle)
                        )

                        self._builders[key] = builder

                builder.add(timestamp, value)

            if self.verbose and self._tick_count % 100 == 0:
                print(
                    "LIVE TICKS:",
                    self._tick_count,
                    flush=True
                )

        except Exception as exc:

            self._error = "TICK HANDLER ERROR: " + str(exc)

            if self.verbose:
                print(self._error, flush=True)

    def get_candles(
        self,
        asset,
        period=60,
        limit=DEFAULT_LIMIT
    ):

        asset = str(asset)
        period = int(period)

        rows = self.store.get_candles(
            asset,
            period,
            limit
        )

        builder = self._builders.get((asset, period))

        forming = (
            getattr(builder, "forming", None)
            if builder else None
        )

        if forming and len(forming) >= 5:

            forming_row = [
                _normalise_ts(forming[0]),
                float(forming[1]),
                float(forming[2]),
                float(forming[3]),
                float(forming[4])
            ]

            if not rows or forming_row[0] > rows[-1][0]:
                rows.append(forming_row)

            elif forming_row[0] == rows[-1][0]:
                rows[-1] = forming_row

        return rows[-max(1, int(limit)):]

    def status(self):

        with self._lock:

            now = int(time.time())

            return {
                "connected": bool(
                    self._connected
                    and not self._closed
                    and getattr(self.qx, "connected", False)
                ),
                "connection": (
                    "CONNECTED"
                    if self._connected
                    and not self._closed
                    and getattr(self.qx, "connected", False)
                    else "DISCONNECTED"
                ),
                "pairs": len(self.assets),
                "assets": list(self.assets),
                "ticks": self._tick_count,
                "candles": self._saved_count,
                "last_tick": self._last_tick,
                "tick_age": (
                    max(0, now - self._last_tick)
                    if self._last_tick else None
                ),
                "error": self._error,
                "timeframe": "M1",
                "timeframes": ["M1", "M5", "M15"],
            }

    def close(self):

        with self._lock:

            if self._closed:
                return

            self._closed = True
            self._connected = False

        try:
            if self.qx:
                self.qx.close()
        except Exception:
            pass

        if self._owns_store:
            self.store.close()


__all__ = [
    "CandleStore",
    "MultiFeed",
    "PERIODS",
    "TIMEFRAMES",
    "DB_PATH"
]