#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QUOTEX CANDLE STORE
MarketQX live OTC M1 feed + SQLite historical candle storage.

Compatible with:
- market_qx_candles.py
- MarketQX
- CandleBuilder
- scan.py

Signal-only. No broker login or auto trading.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
import traceback

from pathlib import Path
from typing import Any, Optional

from market_qx_candles import MarketQX, CandleBuilder


DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")
DEFAULT_PERIODS = [60]
MAX_CANDLES = 2000


def _timestamp(value):
    try:
        ts = float(value)

        if ts > 100000000000:
            ts /= 1000.0

        if ts <= 0:
            return None

        return int(ts)

    except (TypeError, ValueError, OverflowError):
        return None


def _price(value):
    try:
        value = float(value)

        if value <= 0 or value != value:
            return None

        if value == float("inf"):
            return None

        return value

    except (TypeError, ValueError, OverflowError):
        return None


def normalize_candle(candle):
    """
    Internal candle format:
    {
        timestamp, open, close, high, low
    }

    Also accepts:
    [timestamp, open, close, high, low]
    """

    if isinstance(candle, dict):

        ts = (
            candle.get("timestamp")
            or candle.get("time")
            or candle.get("ts")
        )

        op = candle.get("open")
        cl = candle.get("close")
        hi = candle.get("high")
        lo = candle.get("low")

    elif isinstance(candle, (list, tuple)) and len(candle) >= 5:

        ts, op, cl, hi, lo = candle[:5]

    else:
        return None

    ts = _timestamp(ts)
    op = _price(op)
    cl = _price(cl)
    hi = _price(hi)
    lo = _price(lo)

    if None in (ts, op, cl, hi, lo):
        return None

    if hi < lo:
        hi, lo = lo, hi

    hi = max(hi, op, cl)
    lo = min(lo, op, cl)

    return {
        "timestamp": ts,
        "time": ts,
        "open": op,
        "close": cl,
        "high": hi,
        "low": lo,
        "volume": 0
    }


# ============================================================
# SQLITE CANDLE STORE
# ============================================================

class CandleStore:

    def __init__(self, path=DB_PATH):

        self.path = str(path)

        Path(self.path).parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.lock = threading.RLock()

        self.db = sqlite3.connect(
            self.path,
            check_same_thread=False,
            timeout=30
        )

        self.db.row_factory = sqlite3.Row

        with self.lock:

            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=NORMAL")
            self.db.execute("PRAGMA busy_timeout=30000")

            self.db.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    asset TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    ts INTEGER NOT NULL,
                    open REAL NOT NULL,
                    close REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    PRIMARY KEY (asset, period, ts)
                )
            """)

            self.db.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_asset
                ON candles(asset, period, ts)
            """)

            self.db.execute("""
                CREATE TABLE IF NOT EXISTS ticks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    asset TEXT NOT NULL,
                    ts INTEGER NOT NULL,
                    price REAL NOT NULL,
                    direction TEXT DEFAULT ''
                )
            """)

            self.db.execute("""
                CREATE INDEX IF NOT EXISTS idx_ticks_asset
                ON ticks(asset, ts)
            """)

            self.db.commit()

        self.tick_total = 0

    # --------------------------------------------------------
    # SAVE CANDLE
    # --------------------------------------------------------

    def save_candle(self, asset, period, candle):

        asset = str(asset)
        period = int(period)

        row = normalize_candle(candle)

        if not asset or not row or period <= 0:
            return False

        with self.lock:

            self.db.execute("""
                INSERT INTO candles
                (asset, period, ts, open, close, high, low, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)

                ON CONFLICT(asset, period, ts)
                DO UPDATE SET
                    open=excluded.open,
                    close=excluded.close,
                    high=excluded.high,
                    low=excluded.low,
                    volume=excluded.volume
            """, (
                asset,
                period,
                row["timestamp"],
                row["open"],
                row["close"],
                row["high"],
                row["low"],
                row.get("volume", 0)
            ))

            self.db.commit()

        return True

    def save_many(self, asset, period, candles):

        saved = 0

        for candle in candles or []:

            if self.save_candle(asset, period, candle):
                saved += 1

        return saved

    # --------------------------------------------------------
    # SAVE LIVE TICK
    # --------------------------------------------------------

    def add_tick(
        self,
        asset,
        ts,
        price,
        direction=0
    ):

        asset = str(asset)
        ts = _timestamp(ts)
        price = _price(price)

        if not asset or ts is None or price is None:
            return False

        with self.lock:

            self.db.execute("""
                INSERT INTO ticks
                (asset, ts, price, direction)
                VALUES (?, ?, ?, ?)
            """, (
                asset,
                ts,
                price,
                str(direction)
            ))

            self.db.commit()

            self.tick_total += 1

        return True

    # --------------------------------------------------------
    # READ CANDLES
    # --------------------------------------------------------

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
        **kwargs
    ):

        if "timeframe" in kwargs:
            period = kwargs["timeframe"]

        limit = max(1, min(int(limit), MAX_CANDLES))

        with self.lock:

            rows = self.db.execute("""
                SELECT ts, open, close, high, low, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY ts DESC
                LIMIT ?
            """, (
                str(asset),
                int(period),
                limit
            )).fetchall()

        result = []

        for row in reversed(rows):

            result.append({
                "timestamp": int(row["ts"]),
                "time": int(row["ts"]),
                "open": float(row["open"]),
                "close": float(row["close"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "volume": float(row["volume"] or 0)
            })

        return result

    def get(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)

    def load(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)

    def latest(self, asset, period=60):

        rows = self.get_candles(
            asset,
            period=period,
            limit=1
        )

        return rows[-1] if rows else None

    def series(self, min_candles=0, periods=None):

        periods = periods or DEFAULT_PERIODS
        output = {}

        for period in periods:

            for asset in self.get_assets(period):

                candles = self.get_candles(
                    asset,
                    period,
                    MAX_CANDLES
                )

                if len(candles) >= int(min_candles):

                    output.setdefault(asset, {})[
                        str(period)
                    ] = candles

        return output

    # --------------------------------------------------------
    # ASSET INFORMATION
    # --------------------------------------------------------

    def get_assets(self, period=60):

        with self.lock:

            rows = self.db.execute("""
                SELECT DISTINCT asset
                FROM candles
                WHERE period=?
                ORDER BY asset
            """, (int(period),)).fetchall()

        return [row["asset"] for row in rows]

    @property
    def assets(self):
        return self.get_assets()

    def count(self, asset=None, period=60):

        with self.lock:

            if asset:

                row = self.db.execute("""
                    SELECT COUNT(*) AS total
                    FROM candles
                    WHERE asset=? AND period=?
                """, (
                    str(asset),
                    int(period)
                )).fetchone()

            else:

                row = self.db.execute("""
                    SELECT COUNT(*) AS total
                    FROM candles
                    WHERE period=?
                """, (int(period),)).fetchone()

        return int(row["total"] or 0)

    @property
    def total(self):

        with self.lock:

            row = self.db.execute("""
                SELECT COUNT(*) AS total
                FROM candles
            """).fetchone()

        return int(row["total"] or 0)

    @property
    def tick_count(self):

        with self.lock:

            row = self.db.execute("""
                SELECT COUNT(*) AS total
                FROM ticks
            """).fetchone()

        return int(row["total"] or 0)

    # Older dashboard compatibility
    @property
    def ticks(self):
        return self.tick_count

    def close(self):

        with self.lock:

            try:
                self.db.commit()
                self.db.close()
            except Exception:
                pass


# ============================================================
# MARKETQX MULTI-FEED
# ============================================================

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

        self.periods = [
            int(x) for x in (periods or DEFAULT_PERIODS)
        ]

        self.assets_requested = (
            list(assets) if assets else None
        )

        self.store = store or CandleStore()

        self.verbose = bool(verbose)

        self.qx = None

        self.builders = {}
        self.assets = []

        self.connected = False
        self.connection = "DISCONNECTED"

        self.error = ""
        self.last_tick = 0

        self.ticks = 0
        self.candles = 0
        self.history_candles = 0
        self.errors = 0

        self._stop = threading.Event()
        self._history_thread = None

        self._history_seen = {}

        self._lock = threading.RLock()

        self._start(
            wait_instruments=wait_instruments
        )

    # --------------------------------------------------------
    # START FEED
    # --------------------------------------------------------

    def _start(self, wait_instruments=75):

        try:

            print(
                "MULTIFEED STARTING",
                flush=True
            )

            self.qx = MarketQX(
                verbose=self.verbose
            )

            self.qx.connect(
                wait_instruments=wait_instruments
            )

            if not self.qx.connected:
                raise RuntimeError(
                    "MarketQX is not connected"
                )

            self.qx.on_tick(self._on_tick)

            available = list(
                self.qx.instruments.keys()
            )

            if self.assets_requested:

                selected = [
                    asset for asset in self.assets_requested
                    if asset in available
                ]

            else:

                selected = [
                    asset for asset in available
                    if "otc" in asset.lower()
                ]

            if not selected and available:

                selected = [
                    asset for asset in available
                    if "otc" in asset.lower()
                ]

            if not selected:
                raise RuntimeError(
                    "No OTC pairs found in MarketQX instrument list"
                )

            self.assets = sorted(set(selected))

            print(
                "MULTIFEED OTC PAIRS:",
                len(self.assets),
                flush=True
            )

            # Create one builder for every pair and period.
            for asset in self.assets:

                for period in self.periods:

                    key = (asset, period)

                    builder = CandleBuilder(
                        period=period,
                        on_closed=lambda candle,
                        a=asset,
                        p=period:
                        self._on_closed(a, p, candle),
                        maxlen=MAX_CANDLES
                    )

                    self.builders[key] = builder

            # Follow pairs and request history.
            for asset in self.assets:

                for period in self.periods:

                    try:

                        self.qx.follow(
                            asset,
                            period
                        )

                        self.qx.load_history(
                            asset,
                            period,
                            0
                        )

                        time.sleep(0.03)

                    except Exception as exc:

                        self.errors += 1

                        print(
                            "PAIR SUBSCRIBE ERROR:",
                            asset,
                            repr(exc),
                            flush=True
                        )

            self.connected = True
            self.connection = "CONNECTED"

            self._history_thread = threading.Thread(
                target=self._history_worker,
                daemon=True,
                name="history-importer"
            )

            self._history_thread.start()

            print(
                "MULTIFEED CONNECTED:",
                len(self.assets),
                "pairs",
                flush=True
            )

        except Exception as exc:

            self.connected = False
            self.connection = "ERROR"
            self.error = str(exc)
            self.errors += 1

            print(
                "MULTIFEED START ERROR:",
                repr(exc),
                flush=True
            )

            traceback.print_exc()

    # --------------------------------------------------------
    # LIVE TICK HANDLER
    # --------------------------------------------------------

    def _on_tick(
        self,
        asset,
        ts,
        price,
        direction=0
    ):

        try:

            asset = str(asset)

            if asset not in self.assets:
                return

            ts = _timestamp(ts)
            price = _price(price)

            if ts is None or price is None:
                return

            self.store.add_tick(
                asset,
                ts,
                price,
                direction
            )

            self.ticks += 1
            self.last_tick = int(time.time())

            for period in self.periods:

                builder = self.builders.get(
                    (asset, period)
                )

                if builder:
                    builder.add(ts, price)

        except Exception as exc:

            self.errors += 1

            if self.verbose:

                print(
                    "MULTIFEED TICK ERROR:",
                    repr(exc),
                    flush=True
                )

    # --------------------------------------------------------
    # CLOSED CANDLE HANDLER
    # --------------------------------------------------------

    def _on_closed(
        self,
        asset,
        period,
        candle
    ):

        try:

            if self.store.save_candle(
                asset,
                period,
                candle
            ):

                self.candles += 1

        except Exception as exc:

            self.errors += 1

            print(
                "SAVE CANDLE ERROR:",
                asset,
                repr(exc),
                flush=True
            )

    # --------------------------------------------------------
    # HISTORICAL CANDLE IMPORTER
    # --------------------------------------------------------

    def _history_worker(self):

        print(
            "HISTORY IMPORTER STARTED",
            flush=True
        )

        while not self._stop.wait(2):

            if not self.qx:
                continue

            try:

                with self.qx._history_lock:

                    history_snapshot = {
                        asset: list(rows)
                        for asset, rows
                        in self.qx.history.items()
                    }

                for asset, rows in history_snapshot.items():

                    if asset not in self.assets:
                        continue

                    for period in self.periods:

                        key = (asset, period)

                        previous = self._history_seen.get(
                            key,
                            set()
                        )

                        new_rows = []

                        for raw in rows:

                            candle = normalize_candle(raw)

                            if not candle:
                                continue

                            ts = candle["timestamp"]

                            if ts in previous:
                                continue

                            new_rows.append(candle)

                        if not new_rows:
                            continue

                        saved = self.store.save_many(
                            asset,
                            period,
                            new_rows
                        )

                        if saved:

                            seen = previous | {
                                row["timestamp"]
                                for row in new_rows
                            }

                            # Keep recent timestamp tracking bounded.
                            self._history_seen[key] = set(
                                sorted(seen)[-MAX_CANDLES:]
                            )

                            self.history_candles += saved

                            print(
                                "HISTORY IMPORTED:",
                                asset,
                                "period=",
                                period,
                                "saved=",
                                saved,
                                "database=",
                                self.store.count(
                                    asset,
                                    period
                                ),
                                flush=True
                            )

            except Exception as exc:

                self.errors += 1

                print(
                    "HISTORY IMPORTER ERROR:",
                    repr(exc),
                    flush=True
                )

                if self.verbose:
                    traceback.print_exc()

    # --------------------------------------------------------
    # GET CANDLES FOR SCANNER
    # --------------------------------------------------------

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
        **kwargs
    ):

        if "timeframe" in kwargs:
            period = kwargs["timeframe"]

        return self.store.get_candles(
            asset,
            period=period,
            limit=limit
        )

    # --------------------------------------------------------
    # STATUS
    # --------------------------------------------------------

    def status(self):

        database_candles = self.store.total
        database_ticks = self.store.tick_count

        pair_count = len(self.assets)

        return {
            "connected": self.connected,
            "connection": self.connection,

            "pairs": pair_count,
            "pair_count": pair_count,

            "assets": list(self.assets),
            "followed": pair_count,

            "ticks": self.ticks,
            "database_ticks": database_ticks,

            "candles": self.candles,
            "database_candles": database_candles,

            "history_candles": self.history_candles,

            "last_tick": self.last_tick,

            "errors": self.errors,
            "error": self.error,

            "timeframe": "M1",
            "periods": list(self.periods)
        }

    # --------------------------------------------------------
    # CLOSE
    # --------------------------------------------------------

    def close(self):

        self._stop.set()

        self.connected = False
        self.connection = "DISCONNECTED"

        try:

            if self.qx:
                self.qx.close()

        except Exception:
            pass


# ============================================================
# STANDALONE TEST
# ============================================================

if __name__ == "__main__":

    feed = MultiFeed(
        periods=[60],
        wait_instruments=75,
        verbose=True
    )

    try:

        while True:

            time.sleep(10)

            print(
                "FEED STATUS:",
                feed.status(),
                flush=True
            )

            for asset in feed.assets[:3]:

                candles = feed.get_candles(
                    asset,
                    period=60,
                    limit=5
                )

                print(
                    "PAIR:",
                    asset,
                    "CANDLES:",
                    len(candles),
                    flush=True
                )

    except KeyboardInterrupt:
        pass

    finally:
        feed.close()
        feed.store.close()