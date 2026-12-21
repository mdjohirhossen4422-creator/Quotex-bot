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


class CandleStore:

    def __init__(self, path=None):
        self.path = path or DB_PATH
        folder = os.path.dirname(self.path)
        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self.current = {}
        self.init_db()

    def connect(self):
        con = sqlite3.connect(self.path, timeout=30)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def init_db(self):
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
                (id, ticks, updated) VALUES (1, 0, 0)
            """)

    def add_candle(self, pair, period, candle):
        ts = int(candle["time"])
        values = (
            pair, int(period), ts,
            float(candle["open"]),
            float(candle["high"]),
            float(candle["low"]),
            float(candle["close"]),
            float(candle.get("volume", 0) or 0)
        )

        with self.lock, self.connect() as con:
            con.execute("""
                INSERT OR REPLACE INTO candles
                (pair, period, ts, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, values)

    def add_tick(self, pair, price, timestamp=None, period=60):
        timestamp = float(timestamp or time.time())
        price = float(price)
        candle_ts = int(timestamp // period) * period

        if pair not in TARGET_PAIRS or price <= 0:
            return None

        closed = None

        with self.lock:
            key = (pair, int(period))
            current = self.current.get(key)

            if current is None:
                self.current[key] = {
                    "time": candle_ts,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": 1
                }

            elif candle_ts == current["time"]:
                current["high"] = max(current["high"], price)
                current["low"] = min(current["low"], price)
                current["close"] = price
                current["volume"] += 1

            elif candle_ts > current["time"]:
                closed = dict(current)
                self.add_candle(pair, period, closed)

                # Do not create synthetic candles for missing minutes.
                self.current[key] = {
                    "time": candle_ts,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": 1
                }

            else:
                # Ignore late/out-of-order ticks.
                return None

            with self.connect() as con:
                con.execute("""
                    UPDATE feed_stats
                    SET ticks=ticks+1, updated=?
                    WHERE id=1
                """, (int(time.time()),))

        return closed

    def get_candles(
        self, pair, period=60, limit=300,
        completed_only=True
    ):
        with self.lock, self.connect() as con:
            rows = con.execute("""
                SELECT ts, open, high, low, close, volume
                FROM candles
                WHERE pair=? AND period=?
                ORDER BY ts DESC LIMIT ?
            """, (pair, int(period), int(limit))).fetchall()

        result = [tuple(row) for row in reversed(rows)]

        if not completed_only:
            current = self.current_candle(pair, period)
            if current:
                result.append((
                    current["time"], current["open"],
                    current["high"], current["low"],
                    current["close"], current["volume"]
                ))

        return result

    def current_candle(self, pair, period=60):
        with self.lock:
            item = self.current.get((pair, int(period)))
            return dict(item) if item else None

    def count(self):
        with self.connect() as con:
            return int(con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0])

    def total_ticks(self):
        with self.connect() as con:
            row = con.execute(
                "SELECT ticks FROM feed_stats WHERE id=1"
            ).fetchone()
        return int(row[0] if row else 0)

    def assets(self):
        return list(TARGET_PAIRS)


class MultiFeed:

    def __init__(self, assets=None, periods=None,
                 wait_instruments=45, verbose=True):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])
        self.client = MarketQX()
        self.store = None
        self.connected = False
        self.running = False
        self.last_error = None
        self.last_event = None
        self.ticks_received = 0
        self.closed_candles = 0
        self.last_tick = {}
        self.stop_event = threading.Event()
        self.on_closed = None

        self.client.add_callback(self._on_tick)

    def _on_tick(self, pair, price, timestamp):
        if pair not in self.assets or self.store is None:
            return

        self.ticks_received += 1
        self.last_tick[pair] = int(time.time())

        try:
            closed = self.store.add_tick(pair, price, timestamp, 60)
            if closed:
                self.closed_candles += 1
                self.last_event = (
                    "Closed M1 candle: %s at %s"
                    % (pair, closed["time"])
                )
                if self.on_closed:
                    self.on_closed(pair, closed)
        except Exception as exc:
            self.last_error = str(exc)
            log.exception("Candle aggregation failed")

    def start(self, store=None):
        if store is not None:
            self.store = store
        if self.store is None:
            raise ValueError("MultiFeed.start(store) requires CandleStore")
        if self.running:
            return
        self.running = True
        self.client.connect()

    def status(self):
        status = self.client.status()
        return {
            "connected": self.client.connected,
            "client": status,
            "transport_connected": self.client.connected,
            "ticks_received": self.ticks_received,
            "closed_candles": self.closed_candles,
            "last_tick": dict(self.last_tick),
            "last_event": self.last_event,
            "last_error": self.last_error or status.get("last_error"),
            "provider": status.get("provider"),
            "poll_seconds": 0
        }

    def stop(self):
        self.running = False
        self.stop_event.set()
        self.client.close()f