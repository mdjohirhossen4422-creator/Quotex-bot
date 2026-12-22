#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sqlite3
import threading
import time


class CandleStore:
    def __init__(self, db_path=None):
        self.db_path = db_path or os.getenv(
            "CANDLE_DB", "/app/data/candles.db"
        )

        folder = os.path.dirname(self.db_path)
        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(
            self.db_path,
            timeout=30,
            check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def _init_db(self):
        with self.lock:
            with self._connect() as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS candles (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        symbol TEXT NOT NULL,
                        period INTEGER NOT NULL DEFAULT 60,
                        timestamp INTEGER NOT NULL,
                        open REAL NOT NULL,
                        high REAL NOT NULL,
                        low REAL NOT NULL,
                        close REAL NOT NULL,
                        volume REAL DEFAULT 0,
                        UNIQUE(symbol, period, timestamp)
                    )
                """)

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS ticks (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        symbol TEXT NOT NULL,
                        timestamp REAL NOT NULL,
                        price REAL NOT NULL
                    )
                """)

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS feed_status (
                        symbol TEXT PRIMARY KEY,
                        status TEXT,
                        last_tick REAL DEFAULT 0,
                        error TEXT
                    )
                """)

                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_candles_symbol_time
                    ON candles(symbol, period, timestamp)
                """)

                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_ticks_symbol_time
                    ON ticks(symbol, timestamp)
                """)

    def add_candle(
        self,
        symbol,
        timestamp,
        open_price,
        high,
        low,
        close,
        volume=0,
        period=60
    ):
        symbol = str(symbol).upper()
        timestamp = int(timestamp)

        values = (
            symbol,
            int(period),
            timestamp,
            float(open_price),
            float(high),
            float(low),
            float(close),
            float(volume)
        )

        with self.lock:
            with self._connect() as conn:
                conn.execute("""
                    INSERT INTO candles
                    (symbol, period, timestamp, open, high, low, close, volume)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(symbol, period, timestamp)
                    DO UPDATE SET
                        high = MAX(candles.high, excluded.high),
                        low = MIN(candles.low, excluded.low),
                        close = excluded.close,
                        volume = excluded.volume
                """, values)

        return True

    def add_tick(self, symbol, price, timestamp=None):
        symbol = str(symbol).upper()
        price = float(price)
        timestamp = float(timestamp or time.time())

        if price <= 0:
            return False

        with self.lock:
            with self._connect() as conn:
                conn.execute("""
                    INSERT INTO ticks(symbol, timestamp, price)
                    VALUES (?, ?, ?)
                """, (symbol, timestamp, price))

        return True

    def get_candles(
        self,
        symbol,
        period=60,
        limit=100,
        completed_only=True
    ):
        symbol = str(symbol).upper()
        period = int(period)
        limit = max(1, min(int(limit), 5000))

        now = int(time.time())
        params = [symbol, period]

        sql = """
            SELECT timestamp, open, high, low, close, volume
            FROM candles
            WHERE symbol = ? AND period = ?
        """

        if completed_only:
            sql += " AND timestamp + ? <= ?"
            params.extend([period, now])

        sql += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)

        with self.lock:
            with self._connect() as conn:
                rows = conn.execute(sql, params).fetchall()

        rows = list(reversed(rows))

        # Tuple format: timestamp, open, high, low, close
        return [
            (
                int(r["timestamp"]),
                float(r["open"]),
                float(r["high"]),
                float(r["low"]),
                float(r["close"])
            )
            for r in rows
        ]

    def get_latest_tick(self, symbol):
        with self.lock:
            with self._connect() as conn:
                row = conn.execute("""
                    SELECT timestamp, price
                    FROM ticks
                    WHERE symbol = ?
                    ORDER BY timestamp DESC
                    LIMIT 1
                """, (str(symbol).upper(),)).fetchone()

        if not row:
            return None

        return {
            "timestamp": row["timestamp"],
            "price": row["price"]
        }

    def count(self, symbol=None, period=60):
        with self.lock:
            with self._connect() as conn:
                if symbol:
                    row = conn.execute("""
                        SELECT COUNT(*) AS total
                        FROM candles
                        WHERE symbol = ? AND period = ?
                    """, (str(symbol).upper(), int(period))).fetchone()
                else:
                    row = conn.execute("""
                        SELECT COUNT(*) AS total FROM candles
                    """).fetchone()

        return int(row["total"])

    def tick_count(self, symbol=None):
        with self.lock:
            with self._connect() as conn:
                if symbol:
                    row = conn.execute("""
                        SELECT COUNT(*) AS total FROM ticks
                        WHERE symbol = ?
                    """, (str(symbol).upper(),)).fetchone()
                else:
                    row = conn.execute("""
                        SELECT COUNT(*) AS total FROM ticks
                    """).fetchone()

        return int(row["total"])

    def stats(self):
        with self.lock:
            with self._connect() as conn:
                candles = conn.execute(
                    "SELECT COUNT(*) FROM candles"
                ).fetchone()[0]

                ticks = conn.execute(
                    "SELECT COUNT(*) FROM ticks"
                ).fetchone()[0]

                pairs = conn.execute(
                    "SELECT COUNT(DISTINCT symbol) FROM candles"
                ).fetchone()[0]

        return {
            "candles": int(candles),
            "ticks": int(ticks),
            "pairs": int(pairs)
        }

    def get_stats(self):
        return self.stats()

    def set_feed_status(
        self, symbol, status, error=None, last_tick=None
    ):
        symbol = str(symbol).upper()
        last_tick = float(last_tick or 0)

        with self.lock:
            with self._connect() as conn:
                conn.execute("""
                    INSERT INTO feed_status
                    (symbol, status, last_tick, error)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(symbol)
                    DO UPDATE SET
                        status = excluded.status,
                        last_tick = CASE
                            WHEN excluded.last_tick > 0
                            THEN excluded.last_tick
                            ELSE feed_status.last_tick
                        END,
                        error = excluded.error
                """, (symbol, str(status), last_tick, error))

    def get_feed_status(self, symbol=None):
        with self.lock:
            with self._connect() as conn:
                if symbol:
                    row = conn.execute("""
                        SELECT * FROM feed_status WHERE symbol = ?
                    """, (str(symbol).upper(),)).fetchone()

                    return dict(row) if row else None

                rows = conn.execute("""
                    SELECT * FROM feed_status
                """).fetchall()

        return [dict(r) for r in rows]

    def close(self):
        pass
