import os
import sqlite3
import threading
import math


class CandleStore:
    def __init__(self, path=None):
        self.path = path or os.getenv("CANDLE_DB", "data/candles.db")
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        self.lock = threading.RLock()
        self._init_db()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA busy_timeout=30000")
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
        try:
            if isinstance(candle, dict):
                ts = candle.get("timestamp", candle.get("time", candle.get("t")))
                op = candle.get("open", candle.get("o"))
                hi = candle.get("high", candle.get("h"))
                lo = candle.get("low", candle.get("l"))
                cl = candle.get("close", candle.get("c"))
            else:
                if len(candle) < 5:
                    return False
                # Format: timestamp, open, close, high, low
                ts, op, cl, hi, lo = candle[:5]

            if any(v is None for v in (ts, op, hi, lo, cl)):
                return False

            ts = int(float(ts))
            if ts > 10_000_000_000:
                ts //= 1000

            op, hi, lo, cl = map(float, (op, hi, lo, cl))

            if not all(math.isfinite(v) for v in (op, hi, lo, cl)):
                return False

            if hi < lo:
                return False

            with self.lock, self._connect() as db:
                db.execute("""
                    INSERT OR REPLACE INTO candles
                    (symbol, period, timestamp, open, high, low, close)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (str(asset), int(period), ts, op, hi, lo, cl))

            return True

        except (TypeError, ValueError, OverflowError, sqlite3.Error):
            return False

    def add_candle(self, asset, *args):
        if len(args) == 1:
            period, candle = 60, args[0]
        elif len(args) == 2:
            period, candle = args
        elif len(args) == 5:
            period = 60
            ts, op, hi, lo, cl = args
            candle = {
                "timestamp": ts,
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl
            }
        else:
            raise TypeError(
                "add_candle expects (asset, candle), "
                "(asset, period, candle), or five candle values"
            )

        return self.save_candle(asset, period, candle)

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
        completed_only=False,
        **kwargs
    ):
        try:
            limit = max(1, min(int(limit), 5000))
            period = int(period)

            with self.lock, self._connect() as db:
                rows = db.execute("""
                    SELECT timestamp, open, close, high, low
                    FROM candles
                    WHERE symbol=? AND period=?
                    ORDER BY timestamp DESC
                    LIMIT ?
                """, (str(asset), period, limit)).fetchall()

            # Feed stores completed candles only.
            return list(reversed(rows))

        except (TypeError, ValueError, sqlite3.Error):
            return []

    def count(self):
        with self.lock, self._connect() as db:
            row = db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()
        return int(row[0] or 0)

    def count_symbol(self, asset, period=60):
        with self.lock, self._connect() as db:
            row = db.execute("""
                SELECT COUNT(*) FROM candles
                WHERE symbol=? AND period=?
            """, (str(asset), int(period))).fetchone()
        return int(row[0] or 0)

    @property
    def tick_count(self):
        # OTCFeed REST does not provide raw ticks.
        return 0

    def close(self):
        pass