import os
import math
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
        self._init_db()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=30000")
        return db

    def _init_db(self):
        with self.lock, self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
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
                CREATE INDEX IF NOT EXISTS idx_candle_time
                ON candles(symbol, timestamp)
            """)

    @staticmethod
    def normalize_timestamp(value):
        value = int(value)
        if value > 10_000_000_000:
            value //= 1000
        return value

    def add_candle(
        self, symbol, timestamp, open, high, low, close,
        volume=0, complete=True
    ):
        try:
            if not symbol:
                return False

            timestamp = self.normalize_timestamp(timestamp)

            o, h, l, c = map(
                float, (open, high, low, close)
            )
            v = float(volume or 0)

            if timestamp <= 0:
                return False

            if not all(math.isfinite(x) for x in (o, h, l, c, v)):
                return False

            if min(o, h, l, c) <= 0:
                return False

            if h < max(o, l, c) or l > min(o, h, c):
                return False

            with self.lock, self._connect() as db:
                db.execute("""
                    INSERT INTO candles
                    (symbol, timestamp, open, high, low, close,
                     volume, complete)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(symbol, timestamp) DO UPDATE SET
                        open=excluded.open,
                        high=excluded.high,
                        low=excluded.low,
                        close=excluded.close,
                        volume=excluded.volume,
                        complete=excluded.complete
                """, (
                    symbol, timestamp, o, h, l, c, v,
                    int(bool(complete))
                ))

            return True

        except (TypeError, ValueError, OverflowError):
            return False

    def add_many(self, symbol, candles):
        saved = 0

        for candle in candles:
            try:
                saved += int(self.add_candle(
                    symbol=symbol,
                    timestamp=candle.get(
                        "timestamp", candle.get("time")
                    ),
                    open=candle["open"],
                    high=candle["high"],
                    low=candle["low"],
                    close=candle["close"],
                    volume=candle.get("volume", 0),
                    complete=candle.get("complete", True)
                ))
            except (KeyError, TypeError):
                continue

        return saved

    def get_candles(
        self, symbol, limit=200, completed_only=True
    ):
        limit = max(1, min(int(limit), 5000))

        sql = "SELECT * FROM candles WHERE symbol=?"
        args = [symbol]

        if completed_only:
            sql += " AND complete=1"

        sql += " ORDER BY timestamp DESC LIMIT ?"
        args.append(limit)

        with self.lock, self._connect() as db:
            rows = db.execute(sql, args).fetchall()

        return [dict(row) for row in reversed(rows)]

    def count(self, symbol=None):
        with self.lock, self._connect() as db:
            if symbol:
                row = db.execute(
                    "SELECT COUNT(*) AS n FROM candles WHERE symbol=?",
                    (symbol,)
                ).fetchone()
            else:
                row = db.execute(
                    "SELECT COUNT(*) AS n FROM candles"
                ).fetchone()

        return int(row["n"])

    def latest_timestamp(self, symbol):
        with self.lock, self._connect() as db:
            row = db.execute(
                "SELECT MAX(timestamp) AS t FROM candles WHERE symbol=?",
                (symbol,)
            ).fetchone()

        return row["t"]

    def clear_symbol(self, symbol):
        with self.lock, self._connect() as db:
            db.execute(
                "DELETE FROM candles WHERE symbol=?",
                (symbol,)
            )
