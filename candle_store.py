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
        self._init_db()

    def _connect(self):
        con = sqlite3.connect(
            self.db_path,
            timeout=20,
            check_same_thread=False
        )
        con.row_factory = sqlite3.Row
        return con

    def _init_db(self):
        with self._connect() as con:
            con.execute("""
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
            con.execute("""
                CREATE TABLE IF NOT EXISTS feed_status (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    connected INTEGER DEFAULT 0,
                    provider TEXT DEFAULT '',
                    error TEXT DEFAULT '',
                    last_update INTEGER DEFAULT 0
                )
            """)
            con.execute("""
                INSERT OR IGNORE INTO feed_status
                (id, connected, provider, error, last_update)
                VALUES (1, 0, '', '', 0)
            """)
            con.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_symbol_time
                ON candles(symbol, timestamp)
            """)

    def add_candle(
        self, symbol, timestamp, open_price, high, low,
        close, volume=0, complete=1, source="public"
    ):
        values = (
            symbol.upper(),
            int(timestamp),
            float(open_price),
            float(high),
            float(low),
            float(close),
            float(volume or 0),
            int(bool(complete)),
            str(source)
        )

        with self._connect() as con:
            con.execute("""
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
            """, values)

    def get_candles(self, symbol, limit=100, completed_only=True):
        sql = """
            SELECT symbol, timestamp, open, high, low, close,
                   volume, complete, source
            FROM candles
            WHERE symbol=?
        """
        params = [symbol.upper()]

        if completed_only:
            sql += " AND complete=1"

        sql += " ORDER BY timestamp DESC LIMIT ?"
        params.append(int(limit))

        with self._connect() as con:
            rows = con.execute(sql, params).fetchall()

        result = [dict(row) for row in rows]
        result.reverse()
        return result

    def candle_count(self, symbol=None):
        with self._connect() as con:
            if symbol:
                row = con.execute(
                    "SELECT COUNT(*) AS n FROM candles WHERE symbol=?",
                    (symbol.upper(),)
                ).fetchone()
            else:
                row = con.execute(
                    "SELECT COUNT(*) AS n FROM candles"
                ).fetchone()
        return int(row["n"])

    def set_feed_status(self, connected, provider="", error=""):
        with self._connect() as con:
            con.execute("""
                UPDATE feed_status
                SET connected=?, provider=?, error=?, last_update=?
                WHERE id=1
            """, (
                int(bool(connected)),
                str(provider),
                str(error or "")[:1000],
                int(time.time())
            ))

    def get_feed_status(self):
        with self._connect() as con:
            row = con.execute(
                "SELECT * FROM feed_status WHERE id=1"
            ).fetchone()
        return dict(row) if row else {
            "connected": 0,
            "provider": "",
            "error": "No feed status"
        }

    def stats(self):
        with self._connect() as con:
            total = con.execute(
                "SELECT COUNT(*) AS n FROM candles"
            ).fetchone()["n"]

            completed = con.execute(
                "SELECT COUNT(*) AS n FROM candles WHERE complete=1"
            ).fetchone()["n"]

            latest = con.execute(
                "SELECT MAX(timestamp) AS t FROM candles"
            ).fetchone()["t"]

        return {
            "candles": int(total),
            "completed_candles": int(completed),
            "last_candle": int(latest or 0)
        }