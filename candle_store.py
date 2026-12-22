#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import threading
import logging

log = logging.getLogger("CANDLE-STORE")


class CandleStore:
    def __init__(self, db_path=None):
        self.db_path = db_path or os.getenv(
            "CANDLE_DB", "data/candles.db"
        )

        os.makedirs(
            os.path.dirname(self.db_path) or ".",
            exist_ok=True
        )

        self.lock = threading.RLock()
        self.live_ticks = {}
        self.tick_count = 0

        self._init_db()
        log.info("CANDLE DATABASE READY: %s", self.db_path)

    def _connect(self):
        con = sqlite3.connect(
            self.db_path,
            timeout=20
        )
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA busy_timeout=20000")
        return con

    def _init_db(self):
        with self._connect() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    close REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    PRIMARY KEY(symbol, period, timestamp)
                )
            """)

            con.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_symbol
                ON candles(symbol, period, timestamp)
            """)

    def add_tick(self, symbol, timestamp, price, period=60):
        symbol = str(symbol)
        timestamp = float(timestamp)
        price = float(price)

        if price <= 0:
            return False

        bucket = int(timestamp // period) * period

        with self.lock:
            self.live_ticks[symbol] = {
                "timestamp": timestamp,
                "price": price
            }
            self.tick_count += 1

            with self._connect() as con:
                row = con.execute("""
                    SELECT open, close, high, low
                    FROM candles
                    WHERE symbol=? AND period=? AND timestamp=?
                """, (symbol, period, bucket)).fetchone()

                if row:
                    opening = row[0]
                    high = max(row[2], price)
                    low = min(row[3], price)
                else:
                    opening = price
                    high = price
                    low = price

                con.execute("""
                    INSERT OR REPLACE INTO candles
                    (symbol, period, timestamp, open, close, high, low)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    symbol, period, bucket,
                    opening, price, high, low
                ))

                con.execute("""
                    DELETE FROM candles
                    WHERE symbol=? AND period=? AND timestamp NOT IN (
                        SELECT timestamp FROM candles
                        WHERE symbol=? AND period=?
                        ORDER BY timestamp DESC LIMIT 1000
                    )
                """, (symbol, period, symbol, period))

        return True

    def save_candle(self, symbol, candle, period=60):
        if isinstance(candle, dict):
            ts = candle.get("timestamp", candle.get("time"))
            opening = candle.get("open")
            close = candle.get("close")
            high = candle.get("high")
            low = candle.get("low")
        else:
            if len(candle) < 5:
                return False

            ts, opening, close, high, low = candle[:5]

        if None in (ts, opening, close, high, low):
            return False

        ts = int(float(ts) // period * period)

        with self.lock:
            with self._connect() as con:
                con.execute("""
                    INSERT OR REPLACE INTO candles
                    (symbol, period, timestamp, open, close, high, low)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    str(symbol), period, ts,
                    float(opening), float(close),
                    float(high), float(low)
                ))

        return True

    def get_candles(self, symbol, period=60, limit=100):
        with self._connect() as con:
            rows = con.execute("""
                SELECT timestamp, open, close, high, low
                FROM candles
                WHERE symbol=? AND period=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (str(symbol), period, int(limit))).fetchall()

        return list(reversed(rows))

    def get_assets(self):
        with self._connect() as con:
            rows = con.execute("""
                SELECT DISTINCT symbol FROM candles
                ORDER BY symbol
            """).fetchall()

        return [r[0] for r in rows]

    def get_tick(self, symbol):
        with self.lock:
            return self.live_ticks.get(str(symbol))

    def get_stats(self):
        with self._connect() as con:
            candle_count = con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

            pair_count = con.execute(
                "SELECT COUNT(DISTINCT symbol) FROM candles"
            ).fetchone()[0]

        return {
            "ticks": self.tick_count,
            "candles": candle_count,
            "pairs": pair_count
        }

    def clear(self):
        with self._connect() as con:
            con.execute("DELETE FROM candles")

        with self.lock:
            self.live_ticks.clear()
            self.tick_count = 0


class MultiFeed:
    """
    Adapter for market_qx_candles.MarketQX.

    Requires a real MarketQX WebSocket implementation.
    Does not generate simulated market prices.
    """

    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True,
        store=None,
        **kwargs
    ):
        self.assets = assets or []
        self.periods = periods or [60]
        self.wait_instruments = wait_instruments
        self.verbose = verbose
        self.store = store or CandleStore()

        self.client = None
        self.connected = False
        self.error = None
        self.stop_event = threading.Event()
        self.worker = None
        self.subscribed = set()
        self.last_saved = {}

    def connect(self, **kwargs):
        from market_qx_candles import MarketQX

        self.error = None
        self.client = MarketQX()

        log.info("CONNECTING TO MARKETQX")

        self.client.connect()

        deadline = time.time() + self.wait_instruments

        while time.time() < deadline:
            if self.client.instruments:
                break
            if not self.client.connected:
                raise ConnectionError(
                    "MarketQX WebSocket disconnected during discovery"
                )
            time.sleep(1)

        if not self.client.instruments:
            raise TimeoutError(
                "No instruments received from MarketQX"
            )

        log.info(
            "INSTRUMENTS RECEIVED: %s",
            list(self.client.instruments.keys())
        )

        self.connected = True

        self.worker = threading.Thread(
            target=self._poll,
            daemon=True
        )
        self.worker.start()

        return self

    def get_assets(self):
        if not self.client:
            return []

        return list(self.client.instruments.keys())

    def follow(self, symbol):
        if not self.client:
            raise ConnectionError("Feed not connected")

        symbol = str(symbol)

        if symbol not in self.client.instruments:
            raise ValueError(
                "Instrument not found: " + symbol
            )

        if symbol in self.subscribed:
            return True

        result = self.client.follow(symbol)

        self.subscribed.add(symbol)

        log.info("SUBSCRIBED TO %s", symbol)

        return result if result is not None else True

    def _poll(self):
        while not self.stop_event.wait(0.25):
            try:
                if not self.client or not self.client.connected:
                    self.connected = False
                    raise ConnectionError(
                        "MarketQX WebSocket is disconnected"
                    )

                for symbol, builder in self.client.builders.items():
                    # Save the actual candles produced by the
                    # MarketQX client's received ticks.
                    candles = list(builder.candles.values())

                    for candle in candles:
                        if len(candle) < 5:
                            continue

                        key = (symbol, int(candle[0]))

                        values = tuple(candle[:5])

                        if self.last_saved.get(key) != values:
                            self.store.save_candle(
                                symbol,
                                values,
                                period=60
                            )
                            self.last_saved[key] = values

                self.connected = True
                self.error = None

            except Exception as exc:
                self.error = str(exc)
                self.connected = False
                log.exception("FEED POLL ERROR")

                if self.stop_event.wait(5):
                    break

    def status(self):
        stats = self.store.get_stats()

        live_ticks = (
            self.client.tick_count
            if self.client else 0
        )

        return {
            "connected": bool(
                self.connected
                and self.client
                and self.client.connected
            ),
            "connection": (
                "CONNECTED" if self.connected
                else "DISCONNECTED"
            ),
            "pair_count": len(self.get_assets()),
            "ticks": live_ticks,
            "candles": stats["candles"],
            "closed_candles": stats["candles"],
            "subscribed": list(self.subscribed),
            "error": self.error
        }

    def close(self):
        self.stop_event.set()
        self.connected = False

        if self.client:
            try:
                self.client.close()
            except Exception:
                log.exception("WEBSOCKET CLOSE ERROR")

        log.info("FEED CLOSED")