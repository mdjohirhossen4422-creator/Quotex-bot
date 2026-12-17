#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QUOTEX CANDLE STORE — persistent M1 OTC live-tick feed.
Builds genuine candles from received ticks, preserves SQLite history across
reconnects/restarts, and imports server history only when actually received.
Signal-only: no broker login automation and no auto trading.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
import traceback
from pathlib import Path

from market_qx_candles import MarketQX, CandleBuilder

DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")
DEFAULT_PERIODS = [60]
MAX_CANDLES = 2000


def _timestamp(value):
    try:
        ts = float(value)
        if ts > 100_000_000_000:
            ts /= 1000.0
        return int(ts) if ts > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _price(value):
    try:
        number = float(value)
        if 0 < number < float("inf"):
            return number
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def normalize_candle(candle):
    """Normalize [timestamp, open, close, high, low] or candle dictionaries."""
    if isinstance(candle, dict):
        ts = candle.get("timestamp") or candle.get("time") or candle.get("ts")
        op = candle.get("open")
        cl = candle.get("close")
        hi = candle.get("high")
        lo = candle.get("low")
    elif isinstance(candle, (list, tuple)) and len(candle) >= 5:
        ts, op, cl, hi, lo = candle[:5]
    else:
        return None

    ts = _timestamp(ts)
    op, cl, hi, lo = _price(op), _price(cl), _price(hi), _price(lo)
    if None in (ts, op, cl, hi, lo):
        return None

    return {
        "timestamp": ts,
        "time": ts,
        "open": op,
        "close": cl,
        "high": max(hi, op, cl),
        "low": min(lo, op, cl),
        "volume": 0,
    }


class CandleStore:
    def __init__(self, path=DB_PATH):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(
            self.path, check_same_thread=False, timeout=30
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
                    PRIMARY KEY(asset, period, ts)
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

    def save_candle(self, asset, period, candle):
        row = normalize_candle(candle)
        if not row or not str(asset).strip() or int(period) <= 0:
            return False
        with self.lock:
            self.db.execute("""
                INSERT INTO candles
                (asset, period, ts, open, close, high, low, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asset, period, ts) DO UPDATE SET
                    open=excluded.open,
                    close=excluded.close,
                    high=MAX(candles.high, excluded.high),
                    low=MIN(candles.low, excluded.low),
                    volume=excluded.volume
            """, (
                str(asset), int(period), row["timestamp"], row["open"],
                row["close"], row["high"], row["low"], row["volume"]
            ))
            self.db.commit()
        return True

    def save_many(self, asset, period, candles):
        saved = 0
        for candle in candles or []:
            if self.save_candle(asset, period, candle):
                saved += 1
        return saved

    def add_tick(self, asset, ts, price, direction=0):
        ts, price = _timestamp(ts), _price(price)
        if not str(asset).strip() or ts is None or price is None:
            return False
        with self.lock:
            self.db.execute("""
                INSERT INTO ticks(asset, ts, price, direction)
                VALUES (?, ?, ?, ?)
            """, (str(asset), ts, price, str(direction)))
            self.db.commit()
        return True

    def get_candles(self, asset, period=60, limit=200, **kwargs):
        period = kwargs.get("timeframe", period)
        limit = max(1, min(int(limit), MAX_CANDLES))
        with self.lock:
            rows = self.db.execute("""
                SELECT ts, open, close, high, low, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY ts DESC LIMIT ?
            """, (str(asset), int(period), limit)).fetchall()
        return [{
            "timestamp": int(r["ts"]),
            "time": int(r["ts"]),
            "open": float(r["open"]),
            "close": float(r["close"]),
            "high": float(r["high"]),
            "low": float(r["low"]),
            "volume": float(r["volume"] or 0),
        } for r in reversed(rows)]

    def get(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)

    def load(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)

    def latest(self, asset, period=60):
        rows = self.get_candles(asset, period, 1)
        return rows[-1] if rows else None

    def get_assets(self, period=60):
        with self.lock:
            rows = self.db.execute("""
                SELECT DISTINCT asset FROM candles
                WHERE period=? ORDER BY asset
            """, (int(period),)).fetchall()
        return [r["asset"] for r in rows]

    @property
    def assets(self):
        return self.get_assets()

    def count(self, asset=None, period=60):
        with self.lock:
            if asset:
                row = self.db.execute("""
                    SELECT COUNT(*) AS n FROM candles
                    WHERE asset=? AND period=?
                """, (str(asset), int(period))).fetchone()
            else:
                row = self.db.execute("""
                    SELECT COUNT(*) AS n FROM candles WHERE period=?
                """, (int(period),)).fetchone()
        return int(row["n"] or 0)

    @property
    def total(self):
        with self.lock:
            return int(self.db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0])

    @property
    def tick_count(self):
        with self.lock:
            return int(self.db.execute(
                "SELECT COUNT(*) FROM ticks"
            ).fetchone()[0])

    @property
    def ticks(self):
        return self.tick_count

    def series(self, min_candles=0, periods=None):
        output = {}
        for period in periods or DEFAULT_PERIODS:
            for asset in self.get_assets(period):
                rows = self.get_candles(asset, period, MAX_CANDLES)
                if len(rows) >= int(min_candles):
                    output.setdefault(asset, {})[str(period)] = rows
        return output

    def close(self):
        with self.lock:
            try:
                self.db.commit()
                self.db.close()
            except Exception:
                pass


class MultiFeed:
    """Reconnect supervisor with persistent SQLite candle storage."""

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=75,
        verbose=False,
        retry_seconds=12,
        **kwargs
    ):
        self.periods = [int(x) for x in (periods or DEFAULT_PERIODS)]
        self.assets_requested = list(assets) if assets else None
        self.store = store or CandleStore()
        self.verbose = bool(verbose)
        self.retry_seconds = max(5, int(retry_seconds))

        self.qx = None
        self.builders = {}
        self.assets = []
        self.connected = False
        self.connection = "STARTING"
        self.error = ""
        self.last_tick = 0
        self.ticks = 0
        self.candles = 0
        self.history_candles = 0
        self.errors = 0

        self._stop = threading.Event()
        self._lock = threading.RLock()
        self._history_seen = {}
        self._wait_instruments = int(wait_instruments)
        self._supervisor = threading.Thread(
            target=self._supervise,
            daemon=True,
            name="MarketQX-supervisor"
        )
        self._supervisor.start()

    def _on_tick(self, asset, ts, price, direction=0):
        try:
            asset = str(asset)
            if asset not in self.assets:
                return
            ts, price = _timestamp(ts), _price(price)
            if ts is None or price is None:
                return

            self.store.add_tick(asset, ts, price, direction)
            with self._lock:
                self.ticks += 1
                self.last_tick = int(time.time())

            for period in self.periods:
                builder = self.builders.get((asset, period))
                if builder:
                    builder.add(ts, price)

        except Exception as exc:
            with self._lock:
                self.errors += 1
                self.error = str(exc)
            if self.verbose:
                print("TICK HANDLER ERROR:", repr(exc), flush=True)

    def _on_closed(self, asset, period, candle):
        try:
            if self.store.save_candle(asset, period, candle):
                with self._lock:
                    self.candles += 1
                if self.verbose:
                    print(
                        "M1 CANDLE SAVED:",
                        asset,
                        "period=", period,
                        "timestamp=", candle[0],
                        flush=True
                    )
        except Exception as exc:
            with self._lock:
                self.errors += 1
                self.error = str(exc)
            print("CANDLE SAVE ERROR:", asset, repr(exc), flush=True)

    def _seed_builder_from_database(self, asset, period, builder):
        """
        Restore recent stored OHLC into the in-memory builder after reconnect.
        Replays each candle's OHLC within its own minute. Callback is disabled
        during seeding, so old rows are not mistaken for newly closed candles.
        """
        rows = self.store.get_candles(asset, period, MAX_CANDLES)
        callback = builder.on_closed
        builder.on_closed = None
        try:
            for row in rows:
                ts = int(row["timestamp"])
                # All four prices share the candle's own time bucket.
                for price in (
                    row["open"], row["high"], row["low"], row["close"]
                ):
                    builder.add(ts + 1, price)
        finally:
            builder.on_closed = callback

    def _connect_once(self):
        # Public feed mode: no session credential is required or embedded.
        qx = MarketQX(verbose=self.verbose)
        qx.connect(wait_instruments=self._wait_instruments)

        if not getattr(qx, "connected", False):
            try:
                qx.close()
            except Exception:
                pass
            raise RuntimeError("MarketQX handshake did not connect")

        available = list(getattr(qx, "instruments", {}).keys())
        if self.assets_requested:
            chosen = [a for a in self.assets_requested if a in available]
        else:
            chosen = [a for a in available if "otc" in a.lower()]
        if not chosen:
            chosen = [a for a in available if "otc" in a.lower()]
        if not chosen:
            try:
                qx.close()
            except Exception:
                pass
            raise RuntimeError("No OTC pairs found in MarketQX instrument list")

        chosen = sorted(set(chosen))
        with self._lock:
            self.qx = qx
            self.assets = chosen
            self.builders = {}
            self._history_seen = {}

        for asset in chosen:
            for period in self.periods:
                builder = CandleBuilder(
                    period=period,
                    on_closed=lambda candle, a=asset, p=period:
                        self._on_closed(a, p, candle),
                    maxlen=MAX_CANDLES
                )
                self._seed_builder_from_database(asset, period, builder)
                self.builders[(asset, period)] = builder

        qx.on_tick(self._on_tick)

        subscribed = 0
        for asset in chosen:
            for period in self.periods:
                if self._stop.is_set():
                    raise RuntimeError("Feed stopping")
                qx.follow(asset, period)
                qx.load_history(asset, period, 0)
                subscribed += 1
                time.sleep(0.025)

        with self._lock:
            self.connected = True
            self.connection = "CONNECTED"
            self.error = ""

        print(
            "MULTIFEED CONNECTED:",
            len(chosen),
            "OTC pairs; subscriptions:",
            subscribed,
            "stored_candles:",
            self.store.total,
            flush=True
        )

    def _import_history(self):
        qx = self.qx
        if not qx:
            return

        history = getattr(qx, "history", {})
        history_lock = getattr(qx, "_history_lock", None)
        if history_lock:
            with history_lock:
                snapshot = {a: list(rows) for a, rows in history.items()}
        else:
            snapshot = {a: list(rows) for a, rows in history.items()}

        for asset, rows in snapshot.items():
            if asset not in self.assets:
                continue
            for period in self.periods:
                key = (asset, period)
                seen = self._history_seen.setdefault(key, set())
                fresh = []
                for raw in rows:
                    row = normalize_candle(raw)
                    if row and row["timestamp"] not in seen:
                        fresh.append(row)
                if fresh:
                    saved = self.store.save_many(asset, period, fresh)
                    seen.update(x["timestamp"] for x in fresh)
                    if len(seen) > MAX_CANDLES:
                        self._history_seen[key] = set(
                            sorted(seen)[-MAX_CANDLES:]
                        )
                    with self._lock:
                        self.history_candles += saved
                    print(
                        "HISTORY IMPORTED:",
                        asset,
                        "saved=", saved,
                        "received=", len(fresh),
                        flush=True
                    )

    def _supervise(self):
        while not self._stop.is_set():
            try:
                with self._lock:
                    self.connection = "CONNECTING"
                    self.connected = False
                    self.error = ""

                print("MARKETQX CONNECTING...", flush=True)
                self._connect_once()

                while not self._stop.wait(2):
                    qx = self.qx
                    if qx is None or not getattr(qx, "connected", False):
                        raise RuntimeError("MarketQX socket disconnected")
                    self._import_history()

            except Exception as exc:
                with self._lock:
                    self.connected = False
                    self.connection = "RECONNECTING"
                    self.error = str(exc)
                    self.errors += 1
                print("MARKETQX FEED ERROR:", repr(exc), flush=True)
                if self.verbose:
                    traceback.print_exc()

            finally:
                old = self.qx
                self.qx = None
                if old:
                    try:
                        old.close()
                    except Exception:
                        pass
                with self._lock:
                    self.connected = False
                    if not self._stop.is_set():
                        self.connection = "RECONNECTING"

            if not self._stop.is_set():
                print(
                    "RECONNECTING IN",
                    self.retry_seconds,
                    "SECONDS",
                    flush=True
                )
                self._stop.wait(self.retry_seconds)

        self._set_disconnected("Feed stopped")

    def _set_disconnected(self, message=""):
        with self._lock:
            self.connected = False
            self.connection = "DISCONNECTED"
            if message:
                self.error = str(message)

    def get_candles(self, asset, period=60, limit=200, **kwargs):
        period = kwargs.get("timeframe", period)
        return self.store.get_candles(asset, period, limit)

    def status(self):
        with self._lock:
            assets = list(self.assets)
            qx_connected = bool(
                self.qx is not None and getattr(self.qx, "connected", False)
            )
            connected = bool(self.connected and qx_connected)
            connection = self.connection if connected else (
                "RECONNECTING"
                if self.connection in ("CONNECTING", "RECONNECTING")
                else "DISCONNECTED"
            )
            data = {
                "connected": connected,
                "connection": connection,
                "pairs": len(assets),
                "pair_count": len(assets),
                "assets": assets,
                "followed": len(assets),
                "ticks": self.ticks,
                "database_ticks": self.store.tick_count,
                "candles": self.candles,
                "database_candles": self.store.total,
                "history_candles": self.history_candles,
                "last_tick": self.last_tick,
                "errors": self.errors,
                "error": self.error,
                "timeframe": "M1",
                "periods": list(self.periods),
                "ssid_configured": False,
            }
        return data

    def close(self):
        self._stop.set()
        qx = self.qx
        if qx:
            try:
                qx.close()
            except Exception:
                pass
        self._set_disconnected("Feed stopped")


if __name__ == "__main__":
    feed = MultiFeed(periods=[60], wait_instruments=75, verbose=True)
    try:
        while True:
            time.sleep(10)
            print("FEED STATUS:", feed.status(), flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        feed.close()
        feed.store.close()