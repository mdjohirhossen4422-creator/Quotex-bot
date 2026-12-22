#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - CANDLE STORE
Python 3.12
M1 OHLC Candle Storage
SQLite Based
"""

import os
import time
import sqlite3
import threading
from pathlib import Path
from typing import Optional


DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
PERIOD = 60


class CandleStore:

    def __init__(self, db_path=DB_PATH):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(
            parents=True, exist_ok=True
        )

        self.lock = threading.RLock()
        self.connection = None
        self._connect()
        self._create_tables()

    def _connect(self):
        self.connection = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            timeout=30
        )
        self.connection.row_factory = sqlite3.Row

        with self.lock:
            self.connection.execute(
                "PRAGMA journal_mode=WAL"
            )
            self.connection.execute(
                "PRAGMA synchronous=NORMAL"
            )
            self.connection.execute(
                "PRAGMA busy_timeout=30000"
            )

    def _create_tables(self):
        with self.lock:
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
                    PRIMARY KEY (
                        symbol, period, timestamp
                    )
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
                CREATE INDEX IF NOT EXISTS idx_candle_symbol
                ON candles(symbol, timestamp)
            """)

            self.connection.execute("""
                CREATE INDEX IF NOT EXISTS idx_tick_symbol
                ON ticks(symbol, timestamp)
            """)

            self.connection.commit()

    def add_tick(self, symbol, price, timestamp=None):
        symbol = str(symbol).strip().upper()
        price = float(price)

        if not symbol or price <= 0:
            return False

        timestamp = (
            float(timestamp)
            if timestamp is not None
            else time.time()
        )

        candle_time = (
            int(timestamp) // PERIOD
        ) * PERIOD

        with self.lock:
            self.connection.execute("""
                INSERT INTO ticks(symbol, timestamp, price)
                VALUES (?, ?, ?)
            """, (symbol, timestamp, price))

            row = self.connection.execute("""
                SELECT open, high, low, close, volume
                FROM candles
                WHERE symbol=? AND period=? AND timestamp=?
            """, (symbol, PERIOD, candle_time)).fetchone()

            if row:
                candle = (
                    row["open"],
                    max(row["high"], price),
                    min(row["low"], price),
                    price,
                    row["volume"] + 1
                )
            else:
                candle = (
                    price, price, price, price, 1
                )

            self.connection.execute("""
                INSERT OR REPLACE INTO candles
                (symbol, period, timestamp,
                 open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                symbol, PERIOD, candle_time, *candle
            ))

            self.connection.commit()

        return True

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
        symbol = str(symbol).strip().upper()

        values = [
            float(open_price),
            float(high),
            float(low),
            float(close)
        ]

        if not symbol or min(values) <= 0:
            return False

        candle_time = (
            int(float(timestamp)) // int(period)
        ) * int(period)

        with self.lock:
            self.connection.execute("""
                INSERT OR REPLACE INTO candles
                (symbol, period, timestamp,
                 open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                symbol,
                int(period),
                candle_time,
                *values,
                float(volume)
            ))

            self.connection.commit()

        return True

    def get_candles(
        self,
        symbol,
        limit=100,
        period=60,
        **kwargs
    ):
        symbol = str(symbol).strip().upper()

        with self.lock:
            rows = self.connection.execute("""
                SELECT timestamp, open, high, low,
                       close, volume
                FROM candles
                WHERE symbol=? AND period=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (
                symbol,
                int(period),
                int(limit)
            )).fetchall()

        result = [
            {
                "timestamp": row["timestamp"],
                "time": row["timestamp"],
                "open": row["open"],
                "high": row["high"],
                "low": row["low"],
                "close": row["close"],
                "volume": row["volume"]
            }
            for row in reversed(rows)
        ]

        return result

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

        return [
            {
                "timestamp": row["timestamp"],
                "price": row["price"]
            }
            for row in reversed(rows)
        ]

    def get_assets(self):
        with self.lock:
            rows = self.connection.execute("""
                SELECT DISTINCT symbol
                FROM candles
                ORDER BY symbol
            """).fetchall()

        return [row["symbol"] for row in rows]

    def get_candle_count(self, symbol=None):
        with self.lock:
            if symbol:
                row = self.connection.execute("""
                    SELECT COUNT(*) AS total
                    FROM candles WHERE symbol=?
                """, (str(symbol).upper(),)).fetchone()
            else:
                row = self.connection.execute("""
                    SELECT COUNT(*) AS total
                    FROM candles
                """).fetchone()

        return row["total"]

    def get_tick_count(self, symbol=None):
        with self.lock:
            if symbol:
                row = self.connection.execute("""
                    SELECT COUNT(*) AS total
                    FROM ticks WHERE symbol=?
                """, (str(symbol).upper(),)).fetchone()
            else:
                row = self.connection.execute("""
                    SELECT COUNT(*) AS total
                    FROM ticks
                """).fetchone()

        return row["total"]

    def latest_timestamp(self, symbol):
        with self.lock:
            row = self.connection.execute("""
                SELECT MAX(timestamp) AS latest
                FROM candles WHERE symbol=?
            """, (str(symbol).upper(),)).fetchone()

        return row["latest"] if row else None

    def close(self):
        with self.lock:
            if self.connection:
                self.connection.commit()
                self.connection.close()
                self.connection = None


if __name__ == "__main__":
    store = CandleStore()

    print("QX QUANT CANDLE STORE STARTED")
    print("Database:", DB_PATH)
    print("Assets:", store.get_assets())
    print("Candles:", store.get_candle_count())
    print("Ticks:", store.get_tick_count())

    store.close()