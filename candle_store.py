#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sqlite3
import time
from pathlib import Path


DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")


class CandleStore:
    def __init__(self, db_path=DB_PATH):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def connect(self):
        return sqlite3.connect(self.db_path, timeout=30)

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
                    PRIMARY KEY (symbol, timestamp)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS feed_status (
                    id INTEGER PRIMARY KEY,
                    connected INTEGER DEFAULT 0,
                    provider TEXT DEFAULT '',
                    error TEXT DEFAULT '',
                    updated INTEGER DEFAULT 0
                )
            """)
            db.execute("""
                INSERT OR IGNORE INTO feed_status
                (id, connected, provider, error, updated)
                VALUES (1, 0, '', '', 0)
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS candle_lookup
                ON candles(symbol, timestamp)
            """)

    def add_candle(
        self, symbol, timestamp, open_price, high, low,
        close, volume=0, complete=1, source="unknown"
    ):
        with self.connect() as db:
            db.execute("""
                INSERT INTO candles
                (symbol, timestamp, open, high, low, close,
                 volume, complete, source)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, timestamp) DO UPDATE SET
                    open=excluded.open,
                    high=excluded.high,
                    low=excluded.low,
                    close=excluded.close,
                    volume=excluded.volume,
                    complete=excluded.complete,
                    source=excluded.source
            """, (
                symbol.upper(), int(timestamp),
                float(open_price), float(high), float(low),
                float(close), float(volume or 0),
                int(bool(complete)), str(source)
            ))

    def get_candles(self, symbol, limit=100, completed_only=True):
        sql = """
            SELECT symbol, timestamp, open, high, low, close,
                   volume, complete, source
            FROM candles WHERE symbol=?
        """
        params = [symbol.upper()]

        if completed_only:
            sql += " AND complete=1"

        sql += " ORDER BY timestamp DESC LIMIT ?"
        params.append(int(limit))

        with self.connect() as db:
            db.row_factory = sqlite3.Row
            rows = db.execute(sql, params).fetchall()

        return [dict(row) for row in reversed(rows)]

    def count(self, symbol=None):
        with self.connect() as db:
            if symbol:
                row = db.execute(
                    "SELECT COUNT(*) FROM candles WHERE symbol=?",
                    (symbol.upper(),)
                ).fetchone()
            else:
                row = db.execute(
                    "SELECT COUNT(*) FROM candles"
                ).fetchone()
        return int(row[0])

    def stats(self):
        with self.connect() as db:
            total = db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]
            completed = db.execute(
                "SELECT COUNT(*) FROM candles WHERE complete=1"
            ).fetchone()[0]
        return {
            "candles": int(total),
            "completed_candles": int(completed)
        }

    def set_feed_status(self, connected, provider="", error=""):
        with self.connect() as db:
            db.execute("""
                UPDATE feed_status
                SET connected=?, provider=?, error=?, updated=?
                WHERE id=1
            """, (
                int(bool(connected)),
                str(provider),
                str(error or "")[:1000],
                int(time.time())
            ))

    def get_feed_status(self):
        with self.connect() as db:
            db.row_factory = sqlite3.Row
            row = db.execute(
                "SELECT * FROM feed_status WHERE id=1"
            ).fetchone()

        return dict(row) if row else {
            "connected": 0,
            "provider": "",
            "error": "No feed status",
            "updated": 0
        }