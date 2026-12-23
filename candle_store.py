import os
import sqlite3
import threading
from pathlib import Path


class CandleStore:
    def __init__(self, path=None):
        self.path = path or os.getenv(
            "CANDLE_DB", "data/candles.db"
        )
        Path(self.path).parent.mkdir(
            parents=True, exist_ok=True
        )
        self.lock = threading.RLock()
        self.init_db()

    def connect(self):
        db = sqlite3.connect(
            self.path, timeout=30
        )
        db.row_factory = sqlite3.Row
        return db

    def init_db(self):
        with self.lock, self.connect() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    complete INTEGER DEFAULT 1,
                    PRIMARY KEY(symbol, timestamp)
                )
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS candle_lookup
                ON candles(symbol, timestamp)
            """)

    def add_candle(
        self, symbol, timestamp, open, high,
        low, close, volume=0, complete=True
    ):
        timestamp = int(timestamp)

        if timestamp > 10_000_000_000:
            timestamp //= 1000

        values = [
            float(open), float(high),
            float(low), float(close)
        ]

        if not all(
            __import__("math").isfinite(x)
            for x in values
        ):
            return False

        if values[1] < max(values[0], values[3], values[2]):
            return False

        if values[2] > min(values[0], values[3], values[1]):
            return False

        with self.lock, self.connect() as db:
            db.execute("""
                INSERT OR REPLACE INTO candles
                (symbol,timestamp,open,high,low,close,
                 volume,complete)
                VALUES (?,?,?,?,?,?,?,?)
            """, (
                symbol, timestamp,
                values[0], values[1],
                values[2], values[3],
                float(volume or 0),
                int(bool(complete))
            ))

        return True

    def get_candles(
        self, symbol, limit=200,
        completed_only=True
    ):
        query = """
            SELECT * FROM candles
            WHERE symbol=?
        """
        params = [symbol]

        if completed_only:
            query += " AND complete=1"

        query += " ORDER BY timestamp DESC LIMIT ?"
        params.append(max(1, min(int(limit), 5000)))

        with self.lock, self.connect() as db:
            rows = db.execute(
                query, params
            ).fetchall()

        return [
            dict(row)
            for row in reversed(rows)
        ]

    def count(self, symbol=None):
        with self.lock, self.connect() as db:
            if symbol:
                row = db.execute(
                    "SELECT COUNT(*) n FROM candles "
                    "WHERE symbol=?", (symbol,)
                ).fetchone()
            else:
                row = db.execute(
                    "SELECT COUNT(*) n FROM candles"
                ).fetchone()

        return int(row["n"])

    def latest_timestamp(self, symbol):
        with self.lock, self.connect() as db:
            row = db.execute(
                "SELECT MAX(timestamp) t FROM candles "
                "WHERE symbol=?", (symbol,)
            ).fetchone()

        return row["t"]