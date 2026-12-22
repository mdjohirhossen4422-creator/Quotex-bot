import os
import sqlite3
import threading
import time


class CandleStore:
    def __init__(self, path=None):
        self.path = path or os.getenv("CANDLE_DB", "data/candles.db")
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        self.lock = threading.RLock()
        self._init_db()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute("PRAGMA journal_mode=WAL")
        return db

    def _init_db(self):
        with self.lock, self._connect() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    PRIMARY KEY(symbol, period, timestamp)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS ticks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT,
                    timestamp INTEGER
                )
            """)

    def save_candle(self, asset, period, candle):
        if isinstance(candle, dict):
            ts = candle.get("timestamp", candle.get("time", candle.get("t")))
            op = candle.get("open", candle.get("o"))
            hi = candle.get("high", candle.get("h"))
            lo = candle.get("low", candle.get("l"))
            cl = candle.get("close", candle.get("c"))
        else:
            # Accepted order: [timestamp, open, close, high, low]
            if len(candle) < 5:
                return False
            ts, op, cl, hi, lo = candle[:5]

        if any(v is None for v in (ts, op, hi, lo, cl)):
            return False

        ts = int(float(ts))
        if ts > 10_000_000_000:
            ts //= 1000

        values = (float(op), float(hi), float(lo), float(cl))
        if not all(map(lambda x: x == x and abs(x) != float("inf"), values)):
            return False

        with self.lock, self._connect() as db:
            db.execute("""
                INSERT OR REPLACE INTO candles
                (symbol, period, timestamp, open, high, low, close)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (str(asset), int(period), ts, *values))
        return True

    # Backward-compatible method for older files.
    def add_candle(self, asset, *args):
        if len(args) == 1:
            period, candle = 60, args[0]
        elif len(args) == 2:
            period, candle = args
        elif len(args) == 5:
            period = 60
            ts, op, hi, lo, cl = args
            candle = {
                "timestamp": ts, "open": op,
                "high": hi, "low": lo, "close": cl
            }
        else:
            raise TypeError("add_candle expects (asset, candle) or (asset, period, candle)")
        return self.save_candle(asset, period, candle)

    def get_candles(self, asset, period=60, limit=200):
        with self.lock, self._connect() as db:
            rows = db.execute("""
                SELECT timestamp, open, close, high, low
                FROM candles
                WHERE symbol=? AND period=?
                ORDER BY timestamp DESC LIMIT ?
            """, (str(asset), int(period), int(limit))).fetchall()
        return list(reversed(rows))

    def count(self):
        with self.lock, self._connect() as db:
            row = db.execute("SELECT COUNT(*) FROM candles").fetchone()
        return int(row[0] or 0)

    @property
    def tick_count(self):
        # OTCFeed REST candles do not provide raw ticks.
        return 0

    def close(self):
        pass