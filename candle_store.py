# candle_store.py
import sqlite3
import threading
import time
from pathlib import Path


class CandleStore:
    def __init__(self, db_path="data/candles.db"):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.active = {}
        self.tick_count = 0
        self._init_db()

    def _connect(self):
        con = sqlite3.connect(self.db_path, timeout=30)
        con.row_factory = sqlite3.Row
        return con

    def _init_db(self):
        with self._connect() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    minute INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    ticks INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(symbol, minute)
                )
            """)
            con.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_symbol_minute
                ON candles(symbol, minute)
            """)

    @staticmethod
    def _normalise_time(timestamp):
        if timestamp is None:
            return time.time()
        value = float(timestamp)
        if value > 10_000_000_000:
            value /= 1000.0
        return value

    def add_tick(self, symbol, price, timestamp=None):
        symbol = str(symbol or "").strip()
        if not symbol:
            return False

        try:
            price = float(price)
            stamp = self._normalise_time(timestamp)
        except (TypeError, ValueError):
            return False

        if price <= 0:
            return False

        minute = int(stamp // 60) * 60

        with self.lock:
            old = self.active.get(symbol)

            if old is None:
                self.active[symbol] = {
                    "minute": minute,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "ticks": 1
                }

            elif minute == old["minute"]:
                old["high"] = max(old["high"], price)
                old["low"] = min(old["low"], price)
                old["close"] = price
                old["ticks"] += 1

            elif minute > old["minute"]:
                self._save_candle(symbol, old)
                self.active[symbol] = {
                    "minute": minute,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "ticks": 1
                }

            else:
                # পুরোনো timestamp এলে active candle নষ্ট করা হবে না।
                return False

            self.tick_count += 1
            return True

    def _save_candle(self, symbol, candle):
        with self._connect() as con:
            con.execute("""
                INSERT OR REPLACE INTO candles
                (symbol, minute, open, high, low, close, ticks)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                symbol,
                candle["minute"],
                candle["open"],
                candle["high"],
                candle["low"],
                candle["close"],
                candle["ticks"]
            ))

    def get_candles(self, symbol, limit=100, closed_only=True):
        limit = max(1, min(int(limit), 2000))
        with self._connect() as con:
            rows = con.execute("""
                SELECT symbol, minute, open, high, low, close, ticks
                FROM candles
                WHERE symbol = ?
                ORDER BY minute DESC
                LIMIT ?
            """, (symbol, limit)).fetchall()

        result = [dict(row) for row in reversed(rows)]

        if not closed_only:
            with self.lock:
                current = self.active.get(symbol)
                if current:
                    result.append({
                        "symbol": symbol,
                        **current
                    })

        return result

    def get_symbols(self):
        with self._connect() as con:
            rows = con.execute(
                "SELECT DISTINCT symbol FROM candles ORDER BY symbol"
            ).fetchall()
        return [row["symbol"] for row in rows]

    def get_stats(self):
        with self._connect() as con:
            row = con.execute(
                "SELECT COUNT(*) AS total FROM candles"
            ).fetchone()

        with self.lock:
            active_count = len(self.active)
            tick_count = self.tick_count

        return {
            "closed_candles": int(row["total"] or 0),
            "active_symbols": active_count,
            "tick_count": tick_count
        }