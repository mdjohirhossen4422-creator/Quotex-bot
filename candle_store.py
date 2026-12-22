#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""SQLite M1 tick and candle storage for QX Quant."""

import os
import time
import sqlite3
import threading
from pathlib import Path

PERIOD = 60
DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")


def normalize_timestamp(value):
    """Convert seconds or milliseconds to Unix seconds."""
    if value is None:
        return time.time()
    value = float(value)
    if value > 10_000_000_000:
        value /= 1000.0
    return value


class CandleStore:
    def __init__(self, db_path=DB_PATH):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.connection = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            timeout=30
        )
        self.connection.row_factory = sqlite3.Row
        self._setup()

    def _setup(self):
        with self.lock:
            self.connection.execute("PRAGMA journal_mode=WAL")
            self.connection.execute("PRAGMA synchronous=NORMAL")
            self.connection.execute("PRAGMA busy_timeout=30000")

            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    PRIMARY KEY(symbol, period, timestamp)
                )
            """)

            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS ticks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    timestamp REAL NOT NULL,
                    price REAL NOT NULL
                )
            """)

            self.connection.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_symbol_time
                ON candles(symbol, period, timestamp)
            """)

            self.connection.execute("""
                CREATE INDEX IF NOT EXISTS idx_ticks_symbol_time
                ON ticks(symbol, timestamp)
            """)

            self.connection.commit()

    def add_tick(self, symbol, price, timestamp=None, period=PERIOD):
        symbol = str(symbol).strip().upper()
        price = float(price)
        ts = normalize_timestamp(timestamp)
        period = int(period)

        if not symbol or price <= 0 or period <= 0:
            return False

        candle_time = int(ts // period) * period

        with self.lock:
            self.connection.execute("""
                INSERT INTO ticks(symbol, timestamp, price)
                VALUES (?, ?, ?)
            """, (symbol, ts, price))

            old = self.connection.execute("""
                SELECT open, high, low, close, volume
                FROM candles
                WHERE symbol=? AND period=? AND timestamp=?
            """, (symbol, period, candle_time)).fetchone()

            if old:
                op = old["open"]
                high = max(old["high"], price)
                low = min(old["low"], price)
                volume = old["volume"] + 1
            else:
                op = high = low = price
                volume = 1

            self.connection.execute("""
                INSERT OR REPLACE INTO candles
                (symbol, period, timestamp, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                symbol, period, candle_time,
                op, high, low, price, volume
            ))
            self.connection.commit()

        return True

    def add_candle(
        self, symbol, timestamp, open_price,
        high, low, close, volume=0, period=PERIOD
    ):
        symbol = str(symbol).strip().upper()
        ts = normalize_timestamp(timestamp)
        period = int(period)

        op = float(open_price)
        high = float(high)
        low = float(low)
        close = float(close)
        volume = float(volume)

        if not symbol or period <= 0:
            return False
        if min(op, high, low, close) <= 0:
            return False
        if high < max(op, low, close) or low > min(op, high, close):
            return False

        candle_time = int(ts // period) * period

        with self.lock:
            self.connection.execute("""
                INSERT OR REPLACE INTO candles
                (symbol, period, timestamp, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                symbol, period, candle_time,
                op, high, low, close, volume
            ))
            self.connection.commit()

        return True

    def get_candles(
        self, symbol, limit=120, period=PERIOD,
        completed_only=False, **kwargs
    ):
        symbol = str(symbol).strip().upper()
        period = int(period)

        with self.lock:
            rows = self.connection.execute("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE symbol=? AND period=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (symbol, period, int(limit) + 2)).fetchall()

        result = [dict(row) for row in reversed(rows)]

        if completed_only:
            current_bucket = int(time.time() // period) * period
            result = [
                row for row in result
                if int(row["timestamp"]) < current_bucket
            ]

        return result[-int(limit):]

    def get_ticks(self, symbol, limit=100):
        symbol = str(symbol).strip().upper()

        with self.lock:
            rows = self.connection.execute("""
                SELECT timestamp, price
                FROM ticks
                WHERE symbol=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (symbol, int(limit))).fetchall()

        return [dict(row) for row in reversed(rows)]

    def get_assets(self):
        with self.lock:
            rows = self.connection.execute("""
                SELECT DISTINCT symbol FROM candles ORDER BY symbol
            """).fetchall()
        return [row["symbol"] for row in rows]

    def get_candle_count(self, symbol=None):
        with self.lock:
            if symbol:
                row = self.connection.execute(
                    "SELECT COUNT(*) AS n FROM candles WHERE symbol=?",
                    (str(symbol).upper(),)
                ).fetchone()
            else:
                row = self.connection.execute(
                    "SELECT COUNT(*) AS n FROM candles"
                ).fetchone()
        return int(row["n"])

    def get_tick_count(self, symbol=None):
        with self.lock:
            if symbol:
                row = self.connection.execute(
                    "SELECT COUNT(*) AS n FROM ticks WHERE symbol=?",
                    (str(symbol).upper(),)
                ).fetchone()
            else:
                row = self.connection.execute(
                    "SELECT COUNT(*) AS n FROM ticks"
                ).fetchone()
        return int(row["n"])

    def latest_timestamp(self, symbol):
        with self.lock:
            row = self.connection.execute("""
                SELECT MAX(timestamp) AS latest
                FROM candles WHERE symbol=?
            """, (str(symbol).upper(),)).fetchone()
        return row["latest"]

    def get_stats(self):
        return {
            "assets": len(self.get_assets()),
            "candles": self.get_candle_count(),
            "ticks": self.get_tick_count()
        }

    def close(self):
        with self.lock:
            if self.connection:
                self.connection.commit()
                self.connection.close()
                self.connection = None


if __name__ == "__main__":
    db = CandleStore()
    print("CANDLE STORE READY")
    print(db.get_stats())
    db.close()