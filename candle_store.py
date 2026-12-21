#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import threading
import logging

from market_qx_candles import MarketQX, timestamp

log = logging.getLogger("CandleStore")

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
PERIOD = 60


class CandleStore:
    def __init__(self, path=None):
        self.path = path or DB_PATH
        folder = os.path.dirname(self.path)

        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self.db_lock = threading.RLock()
        self.current = {}
        self.assets_set = set()

        self.init_db()

    def connect(self):
        con = sqlite3.connect(
            self.path,
            timeout=30,
            check_same_thread=False
        )
        con.execute("PRAGMA busy_timeout=30000")
        return con

    def init_db(self):
        with self.db_lock, self.connect() as con:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("""
                CREATE TABLE IF NOT EXISTS candles(
                    pair TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    ts INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    PRIMARY KEY(pair, period, ts)
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS feed_stats(
                    id INTEGER PRIMARY KEY,
                    ticks INTEGER DEFAULT 0,
                    updated INTEGER DEFAULT 0
                )
            """)
            con.execute("""
                INSERT OR IGNORE INTO feed_stats
                (id, ticks, updated)
                VALUES(1, 0, 0)
            """)

    def set_assets(self, assets):
        with self.lock:
            self.assets_set = {
                str(x).upper()
                for x in assets
                if x
            }

    def assets(self):
        with self.lock:
            return sorted(self.assets_set)

    def get_assets(self):
        return self.assets()

    def add_candle(self, pair, period, candle):
        try:
            pair = str(pair).upper()
            ts = int(candle["time"])

            op = float(candle["open"])
            hi = float(candle["high"])
            lo = float(candle["low"])
            cl = float(candle["close"])
            vol = float(candle.get("volume", 0) or 0)

            if min(op, hi, lo, cl) <= 0:
                return False

            if hi < max(op, cl) or lo > min(op, cl):
                return False

            if hi < lo:
                return False

            with self.db_lock, self.connect() as con:
                con.execute("""
                    INSERT OR REPLACE INTO candles
                    (pair, period, ts, open, high, low, close, volume)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    pair, int(period), ts,
                    op, hi, lo, cl, vol
                ))

            return True

        except Exception:
            log.exception("Candle save failed")
            return False

    def add_tick(self, pair, price, timestamp_value=None, period=60):
        try:
            pair = str(pair).upper()
            price = float(price)

            stamp = (
                timestamp(timestamp_value)
                if timestamp_value
                else time.time()
            )

            period = int(period)

            if price <= 0 or stamp <= 0 or period <= 0:
                return False

            bucket = int(stamp // period) * period

        except (TypeError, ValueError):
            return False

        key = (pair, period)

        with self.lock:
            current = self.current.get(key)

            if current is None:
                self.current[key] = {
                    "time": bucket,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": 1
                }
                self._count_tick()
                return True

            if bucket < current["time"]:
                return False

            if bucket == current["time"]:
                current["high"] = max(current["high"], price)
                current["low"] = min(current["low"], price)
                current["close"] = price
                current["volume"] += 1
                self._count_tick()
                return True

            self.add_candle(pair, period, dict(current))

            self.current[key] = {
                "time": bucket,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": 1
            }

            self._count_tick()
            return True

    def _count_tick(self):
        try:
            with self.db_lock, self.connect() as con:
                con.execute("""
                    UPDATE feed_stats
                    SET ticks = ticks + 1, updated = ?
                    WHERE id = 1
                """, (int(time.time()),))
        except Exception:
            log.exception("Tick counter failed")

    def current_candle(self, pair, period=60):
        with self.lock:
            item = self.current.get((
                str(pair).upper(),
                int(period)
            ))

            return dict(item) if item else None

    def get_candles(
        self,
        pair,
        period=60,
        limit=300,
        completed_only=True
    ):
        try:
            with self.db_lock, self.connect() as con:
                rows = con.execute("""
                    SELECT ts, open, high, low, close, volume
                    FROM candles
                    WHERE pair = ? AND period = ?
                    ORDER BY ts DESC
                    LIMIT ?
                """, (
                    str(pair).upper(),
                    int(period),
                    max(1, int(limit))
                )).fetchall()

            rows = list(reversed(rows))

            if not completed_only:
                current = self.current_candle(pair, period)

                if current:
                    rows.append(tuple(
                        current[k]
                        for k in (
                            "time", "open", "high",
                            "low", "close", "volume"
                        )
                    ))

            return rows

        except Exception:
            log.exception("Candle read failed")
            return []

    def count(self):
        with self.db_lock, self.connect() as con:
            return con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

    def total_ticks(self):
        with self.db_lock, self.connect() as con:
            return con.execute(
                "SELECT ticks FROM feed_stats WHERE id = 1"
            ).fetchone()[0]


class MultiFeed:
    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=45,
        verbose=True
    ):
        self.assets_filter = {
            str(x).upper() for x in (assets or [])
        }

        self.client = MarketQX()
        self.store = None

        self.running = False
        self.connected = False
        self.last_error = None

        self.ticks_received = 0
        self.closed_candles = 0

        self.last_tick = {}
        self.last_price = {}
        self.symbols = []

        self.stop_event = threading.Event()
        self.thread = None

    def start(self, store):
        self.store = store

        if self.running:
            return True

        self.running = True
        self.stop_event.clear()

        self.thread = threading.Thread(
            target=self._loop,
            daemon=True,
            name="MarketDataFeed"
        )
        self.thread.start()

        return True

    def _bootstrap(self, symbols):
        for symbol in symbols:
            try:
                bars = self.client.get_candles(symbol, 120)

                for candle in bars:
                    if self.store.add_candle(
                        symbol, 60, candle
                    ):
                        self.closed_candles += 1

            except Exception:
                log.exception(
                    "Bootstrap failed: %s",
                    symbol
                )

    def _loop(self):
        bootstrapped = set()

        while self.running and not self.stop_event.is_set():
            try:
                pairs = self.client.get_pairs()

                symbols = [
                    x["symbol"]
                    for x in pairs
                    if isinstance(x, dict) and x.get("symbol")
                ]

                if self.assets_filter:
                    symbols = [
                        s for s in symbols
                        if s in self.assets_filter
                    ]

                self.symbols = sorted(set(symbols))
                self.store.set_assets(self.symbols)

                new_symbols = [
                    s for s in self.symbols
                    if s not in bootstrapped
                ]

                if new_symbols:
                    self._bootstrap(new_symbols)
                    bootstrapped.update(new_symbols)

                latest = self.client.get_latest_many(
                    self.symbols
                )

                now = time.time()

                for symbol in self.symbols:
                    tick = latest.get(symbol)

                    if not isinstance(tick, dict):
                        continue

                    if str(
                        tick.get("marketState", "")
                    ).lower() == "closed":
                        continue

                    if tick.get("stale") is True:
                        continue

                    age = tick.get("quoteAgeSeconds")

                    if age is not None and float(age) > 90:
                        continue

                    price = tick.get("mid")
                    stamp = timestamp(tick.get("timestamp"))

                    if price is None or stamp <= 0:
                        continue

                    if now - stamp > 90 or stamp - now > 15:
                        continue

                    price = float(price)

                    if price <= 0:
                        continue

                    if stamp <= self.last_tick.get(symbol, 0):
                        self.last_price[symbol] = price
                        continue

                    if self.store.add_tick(
                        symbol, price, stamp, 60
                    ):
                        self.last_tick[symbol] = stamp
                        self.last_price[symbol] = price
                        self.ticks_received += 1

                fresh = [
                    s for s, ts in self.last_tick.items()
                    if now - ts <= 90
                ]

                self.connected = bool(fresh)

                if self.connected:
                    self.last_error = None
                elif not self.symbols:
                    self.last_error = "No active Forex symbols"
                elif not latest:
                    self.last_error = "No latest quote data"
                else:
                    self.last_error = "No fresh Forex tick"

            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)[:220]
                log.exception("Feed loop failed")

            self.stop_event.wait(3)

    def status(self):
        now = time.time()

        fresh = {
            s: int(ts)
            for s, ts in self.last_tick.items()
            if now - ts <= 90
        }

        return {
            "connected": bool(fresh),
            "ticks_received": self.ticks_received,
            "closed_candles": self.closed_candles,
            "last_tick": fresh,
            "last_price": dict(self.last_price),
            "last_error": self.last_error,
            "provider": "Biquote public Forex/CFD feed",
            "market_type": "NOT QUOTEX OTC",
            "symbols": list(self.symbols)
        }

    def stop(self):
        self.running = False
        self.stop_event.set()
        self.connected = False