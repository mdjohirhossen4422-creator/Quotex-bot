#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import threading
import logging

from market_qx_candles import MarketQX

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
                (id, ticks, updated) VALUES (1, 0, 0)
            """)

    def set_assets(self, assets):
        with self.lock:
            for asset in assets:
                if asset:
                    self.assets_set.add(str(asset).upper())

    def assets(self):
        with self.lock:
            return sorted(self.assets_set)

    def get_assets(self):
        return self.assets()

    def add_candle(self, pair, period, candle):
        try:
            pair = str(pair).upper()
            values = (
                pair, int(period), int(candle["time"]),
                float(candle["open"]), float(candle["high"]),
                float(candle["low"]), float(candle["close"]),
                float(candle.get("volume", 0) or 0)
            )

            _, _, _, op, hi, lo, cl, _ = values
            if min(op, hi, lo, cl) <= 0:
                return False
            if hi < max(op, cl) or lo > min(op, cl) or hi < lo:
                return False

            with self.db_lock, self.connect() as con:
                con.execute("""
                    INSERT OR REPLACE INTO candles
                    (pair, period, ts, open, high, low, close, volume)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, values)

            self.set_assets([pair])
            return True
        except Exception:
            log.exception("Candle save failed")
            return False

    def add_tick(self, pair, price, timestamp=None, period=60):
        try:
            pair = str(pair).upper()
            price = float(price)
            stamp = float(timestamp or time.time())

            if stamp > 100000000000:
                stamp /= 1000
            if price <= 0 or stamp <= 0:
                return None

            period = int(period)
            bucket = int(stamp // period) * period
        except (TypeError, ValueError):
            return None

        self.set_assets([pair])
        key = (pair, period)

        with self.lock:
            current = self.current.get(key)

            if current is None:
                self.current[key] = {
                    "time": bucket, "open": price,
                    "high": price, "low": price,
                    "close": price, "volume": 1
                }
                self._count_tick()
                return None

            if bucket < current["time"]:
                return None

            if bucket == current["time"]:
                current["high"] = max(current["high"], price)
                current["low"] = min(current["low"], price)
                current["close"] = price
                current["volume"] += 1
                self._count_tick()
                return None

            closed = dict(current)
            self.add_candle(pair, period, closed)

            self.current[key] = {
                "time": bucket, "open": price,
                "high": price, "low": price,
                "close": price, "volume": 1
            }
            self._count_tick()
            return closed

    def _count_tick(self):
        try:
            with self.db_lock, self.connect() as con:
                con.execute("""
                    UPDATE feed_stats
                    SET ticks=ticks+1, updated=?
                    WHERE id=1
                """, (int(time.time()),))
        except Exception:
            log.exception("Tick counter failed")

    def get_candles(self, pair, period=60, limit=300,
                    completed_only=True):
        try:
            with self.db_lock, self.connect() as con:
                rows = con.execute("""
                    SELECT ts, open, high, low, close, volume
                    FROM candles
                    WHERE pair=? AND period=?
                    ORDER BY ts DESC LIMIT ?
                """, (
                    str(pair).upper(), int(period),
                    max(1, int(limit))
                )).fetchall()

            rows = list(reversed(rows))

            if not completed_only:
                current = self.current_candle(pair, period)
                if current:
                    rows.append(tuple(
                        current[k] for k in (
                            "time", "open", "high",
                            "low", "close", "volume"
                        )
                    ))
            return rows
        except Exception:
            log.exception("Candle read failed")
            return []

    def current_candle(self, pair, period=60):
        with self.lock:
            item = self.current.get((
                str(pair).upper(), int(period)
            ))
            return dict(item) if item else None

    def count(self):
        with self.db_lock, self.connect() as con:
            return con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

    def total_ticks(self):
        with self.db_lock, self.connect() as con:
            return con.execute(
                "SELECT ticks FROM feed_stats WHERE id=1"
            ).fetchone()[0]

    def count_candles(self):
        return self.count()

    def count_ticks(self):
        return self.total_ticks()


class MultiFeed:
    """Collects public Forex/CFD quotes. It does not create fake prices."""

    def __init__(self, assets=None, periods=None,
                 wait_instruments=45, verbose=True):
        self.assets = list(assets or [])
        self.periods = list(periods or [60])
        self.client = MarketQX()
        self.store = None
        self.running = False
        self.connected = False
        self.last_error = None
        self.ticks_received = 0
        self.closed_candles = 0
        self.last_tick = {}
        self.symbols = []
        self.stop_event = threading.Event()
        self.thread = None
        self.verbose = verbose

    def start(self, store):
        self.store = store
        if self.running:
            return True

        self.running = True
        self.stop_event.clear()
        self.thread = threading.Thread(
            target=self._loop,
            name="BiquoteMarketFeed",
            daemon=True
        )
        self.thread.start()
        return True

    def _timestamp(self, value):
        if value is None:
            return time.time()
        if isinstance(value, (int, float)):
            stamp = float(value)
            return stamp / 1000 if stamp > 100000000000 else stamp
        from datetime import datetime
        return datetime.fromisoformat(
            str(value).replace("Z", "+00:00")
        ).timestamp()

    def _bootstrap(self, symbols):
        for symbol in symbols:
            bars = self.client.get_candles(symbol, limit=120)
            for candle in bars:
                if self.store.add_candle(symbol, 60, candle):
                    self.closed_candles += 1

    def _loop(self):
        bootstrapped = set()

        while self.running and not self.stop_event.is_set():
            try:
                pairs = self.client.get_pairs()

                if pairs:
                    symbols = [
                        p["symbol"] for p in pairs
                        if p.get("symbol")
                    ]
                    if self.assets:
                        wanted = {x.upper() for x in self.assets}
                        symbols = [s for s in symbols if s in wanted]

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
                        self.symbols[:100]
                    )

                    accepted = 0
                    for symbol in self.symbols:
                        tick = latest.get(symbol)
                        if not isinstance(tick, dict):
                            continue

                        # Never treat stale or closed-market prices as live.
                        if tick.get("marketState") == "closed":
                            continue
                        if tick.get("stale") is True:
                            continue

                        age = tick.get("quoteAgeSeconds")
                        if age is not None and float(age) > 120:
                            continue

                        price = tick.get("mid")
                        if price is None:
                            continue

                        stamp = self._timestamp(
                            tick.get("timestamp")
                        )
                        if time.time() - stamp > 300:
                            continue

                        before = self.store.total_ticks()
                        self.store.add_tick(
                            symbol, price, stamp, 60
                        )
                        if self.store.total_ticks() > before:
                            self.ticks_received += 1
                            self.last_tick[symbol] = int(time.time())
                            accepted += 1

                    if accepted:
                        self.connected = True
                        self.last_error = None
                    else:
                        self.connected = False
                        self.last_error = (
                            "No fresh live quotes. Market may be closed."
                        )
                else:
                    self.connected = False
                    self.last_error = (
                        "Provider returned no active symbols"
                    )

            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)[:240]
                log.exception("Market feed error")

            self.stop_event.wait(5)

    def status(self):
        return {
            "connected": self.connected,
            "ticks_received": self.ticks_received,
            "closed_candles": self.closed_candles,
            "last_tick": dict(self.last_tick),
            "last_error": self.last_error,
            "provider": "Biquote public Forex/CFD feed",
            "market_type": "NOT QUOTEX OTC",
            "symbols": list(self.symbols)
        }

    def stop(self):
        self.running = False
        self.stop_event.set()
        self.connected = False
