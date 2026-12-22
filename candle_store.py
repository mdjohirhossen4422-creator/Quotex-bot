import os
import sqlite3
import threading
import math
import logging
from pathlib import Path

log = logging.getLogger("CandleStore")


class CandleStore:
    def __init__(self, path=None):
        self.path = str(
            path or os.getenv("CANDLE_DB", "data/candles.db")
        )

        Path(self.path).parent.mkdir(
            parents=True, exist_ok=True
        )

        self.lock = threading.RLock()
        self._init_db()

    def _connect(self):
        db = sqlite3.connect(
            self.path,
            timeout=30,
            check_same_thread=False
        )
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def _init_db(self):
        with self.lock:
            db = self._connect()
            try:
                db.execute("PRAGMA journal_mode=WAL")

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
                    CREATE INDEX IF NOT EXISTS idx_candles_symbol
                    ON candles(symbol, period, timestamp)
                """)

                db.execute("""
                    CREATE TABLE IF NOT EXISTS ticks (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        symbol TEXT,
                        timestamp INTEGER
                    )
                """)

                db.commit()

            finally:
                db.close()

    def _normalize_candle(self, candle):
        if isinstance(candle, dict):
            ts = candle.get(
                "timestamp",
                candle.get("time", candle.get("t"))
            )

            op = candle.get("open", candle.get("o"))
            hi = candle.get("high", candle.get("h"))
            lo = candle.get("low", candle.get("l"))
            cl = candle.get("close", candle.get("c"))

        else:
            if not isinstance(candle, (list, tuple)):
                return None

            if len(candle) < 5:
                return None

            # timestamp, open, close, high, low
            ts, op, cl, hi, lo = candle[:5]

        if any(v is None for v in (ts, op, hi, lo, cl)):
            return None

        try:
            ts = int(float(ts))

            # Convert milliseconds to seconds
            if ts > 10_000_000_000:
                ts //= 1000

            op, hi, lo, cl = map(
                float, (op, hi, lo, cl)
            )

        except (ValueError, TypeError, OverflowError):
            return None

        if not all(
            math.isfinite(v)
            for v in (op, hi, lo, cl)
        ):
            return None

        if hi < lo:
            return None

        if hi < max(op, cl):
            return None

        if lo > min(op, cl):
            return None

        if ts <= 0:
            return None

        return ts, op, hi, lo, cl

    def save_candle(self, asset, period=60, candle=None):
        try:
            if candle is None:
                candle = period
                period = 60

            symbol = str(asset).strip()
            period = int(period)

            if not symbol or period <= 0:
                return False

            values = self._normalize_candle(candle)

            if values is None:
                log.warning(
                    "Invalid candle ignored: %s", symbol
                )
                return False

            ts, op, hi, lo, cl = values

            with self.lock:
                db = self._connect()
                try:
                    db.execute("""
                        INSERT INTO candles (
                            symbol, period, timestamp,
                            open, high, low, close
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(symbol, period, timestamp)
                        DO UPDATE SET
                            open=excluded.open,
                            high=excluded.high,
                            low=excluded.low,
                            close=excluded.close
                    """, (
                        symbol, period, ts,
                        op, hi, lo, cl
                    ))

                    db.commit()
                    return True

                finally:
                    db.close()

        except Exception:
            log.exception(
                "Candle save failed: %s", asset
            )
            return False

    def add_candle(self, asset, *args):
        if len(args) == 1:
            return self.save_candle(
                asset, 60, args[0]
            )

        if len(args) == 2:
            return self.save_candle(
                asset, args[0], args[1]
            )

        if len(args) == 5:
            ts, op, hi, lo, cl = args

            return self.save_candle(
                asset,
                60,
                {
                    "timestamp": ts,
                    "open": op,
                    "high": hi,
                    "low": lo,
                    "close": cl
                }
            )

        raise TypeError(
            "Invalid add_candle arguments"
        )

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
        completed_only=False,
        **kwargs
    ):
        try:
            period = int(period)
            limit = max(1, min(int(limit), 5000))

            db = self._connect()
            try:
                rows = db.execute("""
                    SELECT
                        timestamp,
                        open,
                        close,
                        high,
                        low
                    FROM candles
                    WHERE symbol=? AND period=?
                    ORDER BY timestamp DESC
                    LIMIT ?
                """, (
                    str(asset),
                    period,
                    limit
                )).fetchall()

                return list(reversed(rows))

            finally:
                db.close()

        except Exception:
            log.exception(
                "Candle read failed: %s", asset
            )
            return []

    def count(self):
        db = self._connect()
        try:
            result = db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()

            return int(result[0] or 0)

        finally:
            db.close()

    def count_symbol(self, asset, period=60):
        db = self._connect()
        try:
            result = db.execute("""
                SELECT COUNT(*)
                FROM candles
                WHERE symbol=? AND period=?
            """, (
                str(asset),
                int(period)
            )).fetchone()

            return int(result[0] or 0)

        finally:
            db.close()

    def get_symbols(self, period=60):
        db = self._connect()
        try:
            rows = db.execute("""
                SELECT DISTINCT symbol
                FROM candles
                WHERE period=?
                ORDER BY symbol
            """, (int(period),)).fetchall()

            return [row[0] for row in rows]

        finally:
            db.close()

    @property
    def tick_count(self):
        return 0

    def close(self):
        # Connections are closed after every operation.
        pass