import sqlite3
import os
from pathlib import Path


class CandleStore:
    def __init__(self, db_path=None):
        self.db_path = db_path or os.getenv(
            "CANDLE_DB", "data/candles.db"
        )
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    def connect(self):
        con = sqlite3.connect(self.db_path, timeout=30)
        con.row_factory = sqlite3.Row
        return con

    def init_db(self):
        with self.connect() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    minute INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    tick_volume INTEGER DEFAULT 0,
                    PRIMARY KEY(symbol, minute)
                )
            """)

    def save_candles(self, symbol, bars):
        saved = 0
        with self.connect() as con:
            for bar in bars:
                try:
                    minute = int(bar["minute"])
                    values = (
                        symbol, minute,
                        float(bar["open"]),
                        float(bar["high"]),
                        float(bar["low"]),
                        float(bar["close"]),
                        int(bar.get("tick_volume", 0))
                    )
                    con.execute("""
                        INSERT OR REPLACE INTO candles
                        (symbol, minute, open, high, low, close, tick_volume)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                    """, values)
                    saved += 1
                except (KeyError, TypeError, ValueError):
                    continue
        return saved

    def get_candles(self, symbol, limit=100, closed_only=True):
        with self.connect() as con:
            rows = con.execute("""
                SELECT symbol, minute, open, high, low, close, tick_volume
                FROM candles
                WHERE symbol=?
                ORDER BY minute DESC
                LIMIT ?
            """, (symbol, int(limit))).fetchall()
        return [dict(row) for row in reversed(rows)]

    def get_stats(self):
        with self.connect() as con:
            row = con.execute(
                "SELECT COUNT(*) AS total FROM candles"
            ).fetchone()
            symbols = con.execute(
                "SELECT COUNT(DISTINCT symbol) AS total FROM candles"
            ).fetchone()
        return {
            "closed_candles": int(row["total"]),
            "symbols": int(symbols["total"])
        }