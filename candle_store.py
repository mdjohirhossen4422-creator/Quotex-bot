#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sqlite3
import time
from pathlib import Path


class CandleStore:
    def __init__(self, db_path=None):
        self.db_path = db_path or os.getenv(
            "CANDLE_DB", "data/candles.db"
        )
        Path(self.db_path).parent.mkdir(
            parents=True, exist_ok=True
        )
        self.initialize()

    def connect(self):
        db = sqlite3.connect(
            self.db_path,
            timeout=30
        )
        db.execute("PRAGMA journal_mode=WAL")
        return db

    def initialize(self):
        with self.connect() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    complete INTEGER DEFAULT 0,
                    source TEXT DEFAULT '',
                    PRIMARY KEY(symbol, timestamp)
                )
            """)

            db.execute("""
                CREATE TABLE IF NOT EXISTS ticks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    timestamp REAL NOT NULL,
                    price REAL NOT NULL
                )
            """)

            db.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles
                ON candles(symbol, timestamp)
            """)

            db.execute("""
                CREATE INDEX IF NOT EXISTS idx_ticks
                ON ticks(symbol, timestamp)
            """)

    def add_tick(self, symbol, timestamp, price):
        with self.connect() as db:
            db.execute("""
                INSERT INTO ticks(symbol, timestamp, price)
                VALUES (?, ?, ?)
            """, (
                str(symbol).upper(),
                float(timestamp),
                float(price)
            ))

    def add_candle(
        self, symbol, timestamp, open_price,
        high, low, close, volume=0,
        complete=1, source="MarketQX"
    ):
        with self.connect() as db:
            db.execute("""
                INSERT INTO candles(
                    symbol, timestamp, open, high,
                    low, close, volume, complete, source
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, timestamp)
                DO UPDATE SET
                    open=excluded.open,
                    high=excluded.high,
                    low=excluded.low,
                    close=excluded.close,
                    volume=excluded.volume,
                    complete=excluded.complete,
                    source=excluded.source
            """, (
                str(symbol).upper(),
                int(timestamp),
                float(open_price),
                float(high),
                float(low),
                float(close),
                float(volume or 0),
                int(bool(complete)),
                str(source)
            ))

    def get_candles(
        self, symbol, limit=120, completed_only=True
    ):
        sql = """
            SELECT timestamp, open, high, low, close
            FROM candles
            WHERE symbol=?
        """
        params = [str(symbol).upper()]

        if completed_only:
            sql += " AND complete=1"

        sql += " ORDER BY timestamp DESC LIMIT ?"
        params.append(int(limit))

        with self.connect() as db:
            rows = db.execute(sql, params).fetchall()

        return list(reversed(rows))

    def stats(self):
        with self.connect() as db:
            candles = db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

            completed = db.execute(
                "SELECT COUNT(*) FROM candles WHERE complete=1"
            ).fetchone()[0]

            ticks = db.execute(
                "SELECT COUNT(*) FROM ticks"
            ).fetchone()[0]

            last_tick = db.execute(
                "SELECT MAX(timestamp) FROM ticks"
            ).fetchone()[0]

        return {
            "candles": int(candles),
            "completed_candles": int(completed),
            "ticks": int(ticks),
            "last_tick": last_tick
        }

    def clear_old_ticks(self, keep=50000):
        with self.connect() as db:
            db.execute("""
                DELETE FROM ticks
                WHERE id NOT IN (
                    SELECT id FROM ticks
                    ORDER BY id DESC LIMIT ?
                )
            """, (int(keep),))
