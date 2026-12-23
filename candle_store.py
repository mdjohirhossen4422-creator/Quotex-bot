import os
import sqlite3
import threading
import logging
from pathlib import Path

log = logging.getLogger("CandleStore")


class CandleStore:
    def __init__(self, path=None):
        self.path = str(
            path or os.getenv("CANDLE_DB", "data/candles.db")
        )

        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()

        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(
            self.path,
            timeout=30,
            check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_db(self):
        with self.lock:
            with self._connect() as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS candles (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        symbol TEXT NOT NULL,
                        timestamp INTEGER NOT NULL,
                        period INTEGER NOT NULL DEFAULT 60,
                        open REAL NOT NULL,
                        high REAL NOT NULL,
                        low REAL NOT NULL,
                        close REAL NOT NULL,
                        UNIQUE(symbol, timestamp, period)
                    )
                """)

                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_candles_lookup
                    ON candles(symbol, period, timestamp)
                """)

                conn.commit()

    def add_candle(
        self,
        symbol,
        timestamp,
        open,
        high,
        low,
        close,
        period=60
    ):
        try:
            values = (
                str(symbol),
                int(float(timestamp)),
                int(period),
                float(open),
                float(high),
                float(low),
                float(close)
            )

            if values[1] <= 0:
                return False

            if min(values[3:]) <= 0:
                return False

            if values[3] < values[4] or values[3] < values[5]:
                return False

            if values[4] > values[5]:
                return False

            with self.lock:
                with self._connect() as conn:
                    conn.execute("""
                        INSERT INTO candles (
                            symbol, timestamp, period,
                            open, high, low, close
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(symbol, timestamp, period)
                        DO UPDATE SET
                            open=excluded.open,
                            high=excluded.high,
                            low=excluded.low,
                            close=excluded.close
                    """, values)
                    conn.commit()

            return True

        except Exception:
            log.exception("Candle save failed: %s", symbol)
            return False

    def add_candle_dict(self, symbol, candle, period=60):
        return self.add_candle(
            symbol=symbol,
            timestamp=candle.get(
                "timestamp",
                candle.get("time", candle.get("ts"))
            ),
            open=candle.get("open", candle.get("o")),
            high=candle.get("high", candle.get("h")),
            low=candle.get("low", candle.get("l")),
            close=candle.get("close", candle.get("c")),
            period=period
        )

    def get_candles(
        self,
        symbol,
        period=60,
        limit=200,
        completed_only=False
    ):
        try:
            limit = max(1, min(int(limit), 5000))

            with self.lock:
                with self._connect() as conn:
                    if completed_only:
                        rows = conn.execute("""
                            SELECT timestamp, open, close, high, low
                            FROM candles
                            WHERE symbol=? AND period=?
                              AND timestamp + period <= strftime('%s','now')
                            ORDER BY timestamp DESC
                            LIMIT ?
                        """, (str(symbol), int(period), limit)).fetchall()
                    else:
                        rows = conn.execute("""
                            SELECT timestamp, open, close, high, low
                            FROM candles
                            WHERE symbol=? AND period=?
                            ORDER BY timestamp DESC
                            LIMIT ?
                        """, (str(symbol), int(period), limit)).fetchall()

            # Oldest first
            return [
                (
                    row["timestamp"],
                    row["open"],
                    row["close"],
                    row["high"],
                    row["low"]
                )
                for row in reversed(rows)
            ]

        except Exception:
            log.exception("Candle read failed: %s", symbol)
            return []

    def get_assets(self):
        try:
            with self.lock:
                with self._connect() as conn:
                    rows = conn.execute("""
                        SELECT DISTINCT symbol
                        FROM candles
                        ORDER BY symbol
                    """).fetchall()

            return [row["symbol"] for row in rows]

        except Exception:
            log.exception("Asset listing failed")
            return []

    def count(self, symbol=None, period=60):
        try:
            with self.lock:
                with self._connect() as conn:
                    if symbol:
                        row = conn.execute("""
                            SELECT COUNT(*) AS total
                            FROM candles
                            WHERE symbol=? AND period=?
                        """, (str(symbol), int(period))).fetchone()
                    else:
                        row = conn.execute("""
                            SELECT COUNT(*) AS total
                            FROM candles
                            WHERE period=?
                        """, (int(period),)).fetchone()

            return int(row["total"])

        except Exception:
            log.exception("Candle count failed")
            return 0

    def latest_timestamp(self, symbol, period=60):
        try:
            with self.lock:
                with self._connect() as conn:
                    row = conn.execute("""
                        SELECT MAX(timestamp) AS latest
                        FROM candles
                        WHERE symbol=? AND period=?
                    """, (str(symbol), int(period))).fetchone()

            return row["latest"] if row else None

        except Exception:
            log.exception("Latest timestamp failed")
            return None

    def clear(self, symbol=None, period=60):
        with self.lock:
            with self._connect() as conn:
                if symbol:
                    conn.execute("""
                        DELETE FROM candles
                        WHERE symbol=? AND period=?
                    """, (str(symbol), int(period)))
                else:
                    conn.execute("""
                        DELETE FROM candles WHERE period=?
                    """, (int(period),))
                conn.commit()