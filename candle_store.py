#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import threading
import logging

from market_qx_candles import MarketQX, TARGET_PAIRS

log = logging.getLogger("CandleStore")

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
PERIOD = 60


class CandleStore:

    def __init__(self, path=None):
        self.path = path or DB_PATH
        folder = os.path.dirname(self.path)

        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self.db_lock = threading.RLock()
        self.current = {}
        self.discard_first = set()

        self.init_db()

    def connect(self):
        con = sqlite3.connect(
            self.path,
            timeout=30,
            check_same_thread=False
        )
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA busy_timeout=30000")
        return con

    def init_db(self):
        with self.db_lock:
            with self.connect() as con:
                con.execute("""
                    CREATE TABLE IF NOT EXISTS candles (
                        pair TEXT NOT NULL,
                        period INTEGER NOT NULL,
                        ts INTEGER NOT NULL,
                        open REAL NOT NULL,
                        high REAL NOT NULL,
                        low REAL NOT NULL,
                        close REAL NOT NULL,
                        volume REAL DEFAULT 0,
                        PRIMARY KEY(pair, period, ts)
                    )
                """)

                con.execute("""
                    CREATE TABLE IF NOT EXISTS feed_stats (
                        id INTEGER PRIMARY KEY,
                        ticks INTEGER DEFAULT 0,
                        updated INTEGER DEFAULT 0
                    )
                """)

                con.execute("""
                    INSERT OR IGNORE INTO feed_stats
                    (id, ticks, updated)
                    VALUES (1, 0, 0)
                """)

    def add_candle(self, pair, period, candle):
        try:
            values = (
                str(pair),
                int(period),
                int(candle["time"]),
                float(candle["open"]),
                float(candle["high"]),
                float(candle["low"]),
                float(candle["close"]),
                float(candle.get("volume", 0))
            )

            with self.db_lock:
                with self.connect() as con:
                    con.execute("""
                        INSERT OR REPLACE INTO candles
                        (pair, period, ts, open, high, low, close, volume)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """, values)

            return True

        except Exception:
            log.exception("Candle save failed: %s", pair)
            return False

    def add_tick(self, pair, price, timestamp=None, period=60):
        if pair not in TARGET_PAIRS:
            return None

        try:
            price = float(price)
            timestamp = float(
                timestamp if timestamp is not None else time.time()
            )
            period = int(period)
        except (TypeError, ValueError):
            return None

        if price <= 0 or timestamp <= 0 or period <= 0:
            return None

        candle_ts = int(timestamp // period) * period
        key = (pair, period)

        with self.lock:
            current = self.current.get(key)

            # First observed candle may be incomplete.
            if current is None:
                self.current[key] = {
                    "time": candle_ts,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": 1
                }

                self.discard_first.add(key)
                self._count_tick()
                return None

            # Ignore old/out-of-order ticks.
            if candle_ts < current["time"]:
                return None

            # Update current candle.
            if candle_ts == current["time"]:
                current["high"] = max(current["high"], price)
                current["low"] = min(current["low"], price)
                current["close"] = price
                current["volume"] += 1

                self._count_tick()
                return None

            # A new minute started: previous candle is closed.
            closed = dict(current)

            if key in self.discard_first:
                self.discard_first.discard(key)
                closed = None
            else:
                self.add_candle(pair, period, closed)

            self.current[key] = {
                "time": candle_ts,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": 1
            }

            self._count_tick()
            return closed

    def _count_tick(self):
        try:
            with self.db_lock:
                with self.connect() as con:
                    con.execute("""
                        UPDATE feed_stats
                        SET ticks = ticks + 1, updated = ?
                        WHERE id = 1
                    """, (int(time.time()),))
        except Exception:
            log.exception("Tick counter update failed")

    def get_candles(
        self,
        pair,
        period=60,
        limit=300,
        completed_only=True
    ):
        try:
            with self.db_lock:
                with self.connect() as con:
                    rows = con.execute("""
                        SELECT ts, open, high, low, close, volume
                        FROM candles
                        WHERE pair = ? AND period = ?
                        ORDER BY ts DESC
                        LIMIT ?
                    """, (
                        pair,
                        int(period),
                        int(limit)
                    )).fetchall()

            result = [
                tuple(row)
                for row in reversed(rows)
            ]

            if not completed_only:
                current = self.current_candle(pair, period)

                if current:
                    result.append((
                        current["time"],
                        current["open"],
                        current["high"],
                        current["low"],
                        current["close"],
                        current["volume"]
                    ))

            return result

        except Exception:
            log.exception("Candle read failed: %s", pair)
            return []

    def current_candle(self, pair, period=60):
        with self.lock:
            item = self.current.get((pair, int(period)))
            return dict(item) if item else None

    def count(self):
        try:
            with self.db_lock:
                with self.connect() as con:
                    row = con.execute(
                        "SELECT COUNT(*) FROM candles"
                    ).fetchone()

            return int(row[0] if row else 0)

        except Exception:
            log.exception("Candle count failed")
            return 0

    def total_ticks(self):
        try:
            with self.db_lock:
                with self.connect() as con:
                    row = con.execute(
                        "SELECT ticks FROM feed_stats WHERE id = 1"
                    ).fetchone()

            return int(row[0] if row else 0)

        except Exception:
            log.exception("Tick count failed")
            return 0

    def assets(self):
        return list(TARGET_PAIRS)


class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=45,
        verbose=True
    ):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])

        self.client = MarketQX()
        self.store = None
        self.running = False

        self.last_error = None
        self.last_event = None
        self.ticks_received = 0
        self.closed_candles = 0
        self.last_tick = {}

        self.on_closed = None
        self.lock = threading.RLock()

        self.client.add_callback(self._on_tick)

    @property
    def connected(self):
        return bool(self.client.connected)

    def _on_tick(self, pair, price, timestamp):
        if pair not in self.assets or self.store is None:
            return

        try:
            closed = self.store.add_tick(
                pair,
                price,
                timestamp,
                PERIOD
            )

            with self.lock:
                self.ticks_received += 1
                self.last_tick[pair] = int(time.time())

            if closed:
                with self.lock:
                    self.closed_candles += 1

                self.last_event = (
                    "Closed M1 candle: %s at %s"
                    % (pair, closed["time"])
                )

                log.info(
                    "M1 CLOSED %s O=%s H=%s L=%s C=%s",
                    pair,
                    closed["open"],
                    closed["high"],
                    closed["low"],
                    closed["close"]
                )

                if self.on_closed:
                    self.on_closed(pair, closed)

        except Exception as exc:
            self.last_error = str(exc)
            log.exception("Tick processing failed")

    def start(self, store=None):
        if store is not None:
            self.store = store

        if self.store is None:
            raise ValueError(
                "MultiFeed.start(store) requires CandleStore"
            )

        if self.running:
            return

        self.running = True

        try:
            self.client.connect()
            log.info("MarketQX feed worker started")
        except Exception as exc:
            self.last_error = str(exc)
            self.running = False
            log.exception("MarketQX connection failed")
            raise

    def status(self):
        try:
            client_status = self.client.status() or {}
        except Exception as exc:
            client_status = {"last_error": str(exc)}

        with self.lock:
            received = self.ticks_received
            closed = self.closed_candles
            last_tick = dict(self.last_tick)

        return {
            "connected": self.connected,
            "transport_connected": self.connected,
            "ticks_received": received,
            "closed_candles": closed,
            "last_tick": last_tick,
            "last_event": self.last_event,
            "last_error": (
                self.last_error
                or client_status.get("last_error")
            ),
            "provider": client_status.get("provider"),
            "client": client_status
        }

    def stop(self):
        self.running = False

        try:
            self.client.close()
        except Exception:
            log.exception("MarketQX close failed")

        log.info("MarketQX feed stopped")
