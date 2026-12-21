#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import logging
import threading

from market_qx_candles import MarketQX

log = logging.getLogger("CandleStore")

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")


class CandleStore:
    def __init__(self, path=None):
        self.path = path or DB_PATH
        folder = os.path.dirname(self.path)
        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self.db_lock = threading.RLock()
        self.current = {}
        self.asset_names = set()
        self.init_db()

    def connect_db(self):
        con = sqlite3.connect(
            self.path, timeout=30,
            check_same_thread=False
        )
        con.execute("PRAGMA busy_timeout=30000")
        return con

    def init_db(self):
        with self.db_lock, self.connect_db() as con:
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
                    PRIMARY KEY(pair,period,ts)
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS feed_stats(
                    id INTEGER PRIMARY KEY,
                    ticks INTEGER DEFAULT 0
                )
            """)
            con.execute("""
                INSERT OR IGNORE INTO feed_stats(id,ticks)
                VALUES(1,0)
            """)

    def set_assets(self, assets):
        with self.lock:
            self.asset_names = {
                str(x) for x in assets if x
            }

    def assets(self):
        with self.lock:
            return sorted(self.asset_names)

    def add_candle(self, pair, period, candle):
        try:
            ts, op, high, low, close = map(
                float, candle[:5]
            )

            if min(op, high, low, close) <= 0:
                return False
            if high < max(op, close, low):
                return False
            if low > min(op, close, high):
                return False

            with self.db_lock, self.connect_db() as con:
                con.execute("""
                    INSERT OR REPLACE INTO candles
                    (pair,period,ts,open,high,low,close,volume)
                    VALUES(?,?,?,?,?,?,?,?)
                """, (
                    str(pair), int(period), int(ts),
                    op, high, low, close, 0
                ))
            return True
        except Exception:
            log.exception("Candle save failed")
            return False

    def add_tick(self, pair, price, stamp, period=60):
        try:
            pair = str(pair)
            price = float(price)
            stamp = float(stamp)
            period = int(period)

            if price <= 0 or stamp <= 0 or period <= 0:
                return False
            if stamp > 100000000000:
                stamp /= 1000

            bucket = int(stamp // period) * period
            key = (pair, period)

            with self.lock:
                current = self.current.get(key)

                if current is None:
                    self.current[key] = [
                        bucket, price, price, price, price
                    ]
                elif bucket < current[0]:
                    return False
                elif bucket == current[0]:
                    current[2] = price
                    current[3] = max(current[3], price)
                    current[4] = min(current[4], price)
                else:
                    self.add_candle(pair, period, current)
                    self.current[key] = [
                        bucket, price, price, price, price
                    ]

            with self.db_lock, self.connect_db() as con:
                con.execute("""
                    UPDATE feed_stats
                    SET ticks=ticks+1 WHERE id=1
                """)
            return True

        except Exception:
            log.exception("Tick processing failed")
            return False

    def get_candles(
        self, pair, period=60, limit=300,
        completed_only=True
    ):
        try:
            with self.db_lock, self.connect_db() as con:
                rows = con.execute("""
                    SELECT ts,open,high,low,close,volume
                    FROM candles
                    WHERE pair=? AND period=?
                    ORDER BY ts DESC LIMIT ?
                """, (
                    str(pair), int(period),
                    max(1, int(limit))
                )).fetchall()

            rows = list(reversed(rows))

            if not completed_only:
                current = self.current_candle(pair, period)
                if current:
                    rows.append(tuple(current))

            return rows
        except Exception:
            log.exception("Candle read failed")
            return []

    def current_candle(self, pair, period=60):
        with self.lock:
            item = self.current.get((
                str(pair), int(period)
            ))
            return tuple(item) if item else None

    def count(self):
        with self.db_lock, self.connect_db() as con:
            return con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

    def total_ticks(self):
        with self.db_lock, self.connect_db() as con:
            row = con.execute(
                "SELECT ticks FROM feed_stats WHERE id=1"
            ).fetchone()
            return row[0] if row else 0


class MultiFeed:
    def __init__(self, assets=None, periods=None, **kwargs):
        self.requested = list(assets or [])
        self.periods = list(periods or [60])
        self.client = MarketQX()

        self.store = None
        self.running = False
        self.connected = False
        self.last_error = None
        self.ticks_received = 0
        self.symbols = []
        self.matched = {}
        self.thread = None
        self.stop_event = threading.Event()
        self.lock = threading.RLock()
        self.last_tick = {}

    @staticmethod
    def normalize(value):
        return "".join(
            c for c in str(value).upper()
            if c.isalnum()
        )

    def _match_symbols(self, available):
        found = {}
        for wanted in self.requested:
            target = self.normalize(wanted)
            match = next(
                (
                    symbol for symbol in available
                    if self.normalize(symbol) == target
                ),
                None
            )
            if match:
                found[wanted] = match
        return found

    def _on_tick(self, symbol, stamp, price):
        if not self.store:
            return

        try:
            ok = self.store.add_tick(
                symbol, price, stamp, 60
            )
            if ok:
                with self.lock:
                    self.ticks_received += 1
                    self.last_tick[symbol] = time.time()
        except Exception:
            log.exception("Tick callback failed")

    def start(self, store):
        self.store = store
        if self.running:
            return True

        self.stop_event.clear()
        self.running = True
        self.thread = threading.Thread(
            target=self._loop,
            daemon=True,
            name="QXLiveFeed"
        )
        self.thread.start()
        return True

    def _loop(self):
        while self.running and not self.stop_event.is_set():
            try:
                if not self.client.connect(wait_instruments=30):
                    raise RuntimeError(
                        self.client.last_error or
                        "WebSocket connection failed"
                    )

                available = self.client.symbols()
                self.symbols = available
                self.matched = self._match_symbols(available)
                self.store.set_assets(available)

                self.client.on_tick(self._on_tick)

                for wanted, actual in self.matched.items():
                    if not self.client.follow(actual, 60):
                        log.warning(
                            "Could not subscribe: %s", actual
                        )

                missing = [
                    x for x in self.requested
                    if x not in self.matched
                ]
                if missing:
                    self.last_error = (
                        "Instrument not found: " +
                        ", ".join(missing)
                    )
                else:
                    self.last_error = None

                self.connected = True

                while (
                    self.running
                    and not self.stop_event.wait(2)
                    and self.client.connected
                ):
                    pass

                if not self.stop_event.is_set():
                    self.last_error = (
                        self.client.last_error or
                        "Feed disconnected; reconnecting"
                    )

            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)[:250]
                log.exception("Feed loop error")

            finally:
                self.connected = False
                self.client.close()

            if not self.stop_event.is_set():
                self.stop_event.wait(5)

    def status(self):
        now = time.time()
        with self.lock:
            fresh = {
                symbol: int(stamp)
                for symbol, stamp in self.last_tick.items()
                if now - stamp < 90
            }

        return {
            "connected": bool(fresh),
            "ticks_received": self.ticks_received,
            "symbols": self.symbols,
            "matched": dict(self.matched),
            "last_tick": fresh,
            "last_error": self.last_error,
            "provider": "Quotex public WebSocket",
            "market_type": "Live ticks; OTC availability unverified"
        }

    def stop(self):
        self.running = False
        self.stop_event.set()
        self.client.close()