#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SQLite M1 candle aggregation from received ticks only."""
import os
import time
import sqlite3
import threading
import logging
from market_qx_candles import MarketQX, TARGET_PAIRS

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
        self.discard_first = set()
        self.init_db()

    def connect(self):
        con = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        con.execute("PRAGMA busy_timeout=30000")
        return con

    def init_db(self):
        with self.db_lock, self.connect() as con:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("""CREATE TABLE IF NOT EXISTS candles(
                pair TEXT NOT NULL, period INTEGER NOT NULL, ts INTEGER NOT NULL,
                open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                close REAL NOT NULL, volume REAL DEFAULT 0,
                PRIMARY KEY(pair,period,ts))""")
            con.execute("""CREATE TABLE IF NOT EXISTS feed_stats(
                id INTEGER PRIMARY KEY, ticks INTEGER DEFAULT 0, updated INTEGER DEFAULT 0)""")
            con.execute("INSERT OR IGNORE INTO feed_stats(id,ticks,updated) VALUES(1,0,0)")

    def add_candle(self, pair, period, candle):
        try:
            vals = (str(pair), int(period), int(candle["time"]), float(candle["open"]),
                    float(candle["high"]), float(candle["low"]), float(candle["close"]),
                    float(candle.get("volume", 0)))
            with self.db_lock, self.connect() as con:
                con.execute("""INSERT OR REPLACE INTO candles
                    (pair,period,ts,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?,?)""", vals)
            return True
        except Exception:
            log.exception("Candle save failed for %s", pair)
            return False

    def add_tick(self, pair, price, timestamp=None, period=60):
        if pair not in TARGET_PAIRS:
            return None
        try:
            price = float(price)
            timestamp = float(timestamp if timestamp is not None else time.time())
            period = int(period)
        except (TypeError, ValueError):
            return None
        if price <= 0 or timestamp <= 0 or period <= 0:
            return None
        # Normalize millisecond timestamps.
        if timestamp > 100000000000:
            timestamp /= 1000.0
        bucket = int(timestamp // period) * period
        key = (pair, period)
        with self.lock:
            cur = self.current.get(key)
            if cur is None:
                self.current[key] = {"time": bucket, "open": price, "high": price,
                                     "low": price, "close": price, "volume": 1}
                self.discard_first.add(key)
                self._count_tick()
                return None
            if bucket < cur["time"]:
                return None
            if bucket == cur["time"]:
                cur["high"] = max(cur["high"], price)
                cur["low"] = min(cur["low"], price)
                cur["close"] = price
                cur["volume"] += 1
                self._count_tick()
                return None
            closed = dict(cur)
            if key in self.discard_first:
                self.discard_first.discard(key)
                closed = None
            else:
                self.add_candle(pair, period, closed)
            self.current[key] = {"time": bucket, "open": price, "high": price,
                                 "low": price, "close": price, "volume": 1}
            self._count_tick()
            return closed

    def _count_tick(self):
        try:
            with self.db_lock, self.connect() as con:
                con.execute("UPDATE feed_stats SET ticks=ticks+1,updated=? WHERE id=1",
                            (int(time.time()),))
        except Exception:
            log.exception("Tick counter update failed")

    def get_candles(self, pair, period=60, limit=300, completed_only=True):
        try:
            with self.db_lock, self.connect() as con:
                rows = con.execute("""SELECT ts,open,high,low,close,volume FROM candles
                    WHERE pair=? AND period=? ORDER BY ts DESC LIMIT ?""",
                    (pair, int(period), max(1, int(limit)))).fetchall()
            result = [tuple(x) for x in reversed(rows)]
            if not completed_only:
                cur = self.current_candle(pair, period)
                if cur:
                    result.append((cur["time"],cur["open"],cur["high"],cur["low"],cur["close"],cur["volume"]))
            return result
        except Exception:
            log.exception("Candle read failed for %s", pair)
            return []

    def current_candle(self, pair, period=60):
        with self.lock:
            item = self.current.get((pair, int(period)))
            return dict(item) if item else None

    def count(self):
        try:
            with self.db_lock, self.connect() as con:
                row = con.execute("SELECT COUNT(*) FROM candles").fetchone()
            return int(row[0] if row else 0)
        except Exception:
            log.exception("Candle count failed")
            return 0

    def total_ticks(self):
        try:
            with self.db_lock, self.connect() as con:
                row = con.execute("SELECT ticks FROM feed_stats WHERE id=1").fetchone()
            return int(row[0] if row else 0)
        except Exception:
            log.exception("Tick count failed")
            return 0

    # Compatibility aliases for older dashboard versions.
    def count_candles(self):
        return self.count()

    def count_ticks(self):
        return self.total_ticks()

    def assets(self):
        return list(TARGET_PAIRS)

    def get_assets(self):
        return self.assets()

class MultiFeed:
    def __init__(self, assets=None, periods=None, wait_instruments=45, verbose=True):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])
        self.client = MarketQX()
        self.store = None
        self.running = False
        self.last_error = None
        self.last_event = None
        self.ticks_received = 0
        self.closed_candles = 0
        self.last_tick = {}
        self.on_closed = None
        self.lock = threading.RLock()
        self.client.add_callback(self._on_tick)

    @property
    def connected(self):
        return bool(self.client.connected)

    def _on_tick(self, pair, price, timestamp):
        if pair not in self.assets or self.store is None:
            return
        try:
            closed = self.store.add_tick(pair, price, timestamp, PERIOD)
            with self.lock:
                self.ticks_received += 1
                self.last_tick[pair] = int(time.time())
            if closed:
                with self.lock:
                    self.closed_candles += 1
                self.last_event = f"Closed M1 candle: {pair} at {closed['time']}"
                log.info("M1 CLOSED %s O=%s H=%s L=%s C=%s",
                         pair, closed["open"], closed["high"], closed["low"], closed["close"])
                if self.on_closed:
                    self.on_closed(pair, closed)
        except Exception as exc:
            self.last_error = str(exc)
            log.exception("Tick processing failed")

    def start(self, store=None):
        if store is not None:
            self.store = store
        if self.store is None:
            raise ValueError("MultiFeed.start(store) requires CandleStore")
        if self.running:
            return
        self.running = True
        self.client.connect()
        log.info("MarketQX feed thread started")

    def status(self):
        client = self.client.status()
        with self.lock:
            ticks, closed, last = self.ticks_received, self.closed_candles, dict(self.last_tick)
        return {"connected": self.connected, "ticks_received": ticks,
                "closed_candles": closed, "last_tick": last,
                "last_event": self.last_event,
                "last_error": self.last_error or client.get("last_error"),
                "provider": client.get("provider"), "client": client}

    def stop(self):
        self.running = False
        self.client.close()
