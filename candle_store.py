#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - OTCFeed Candle Store
M1 completed candles, SQLite storage.
Free OTCFeed data is delayed.
"""

import os
import time
import sqlite3
import threading
import logging

from market_qx_candles import MarketQX

log = logging.getLogger("CandleStore")

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

TARGET_PAIRS = (
    "USDBDT_otc",
    "AUDCHF_otc",
)

PERIODS = (60,)


class CandleStore:

    def __init__(self, db_path=None):
        self.db_path = db_path or DB_PATH

        folder = os.path.dirname(self.db_path)
        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(
            self.db_path,
            timeout=30,
            check_same_thread=False
        )
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_db(self):
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    symbol TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    complete INTEGER DEFAULT 1,
                    PRIMARY KEY(symbol, period, timestamp)
                )
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_lookup
                ON candles(symbol, period, timestamp)
            """)

            conn.execute("""
                CREATE TABLE IF NOT EXISTS feed_stats (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    fetched_candles INTEGER DEFAULT 0,
                    updated_at INTEGER DEFAULT 0
                )
            """)

            conn.execute("""
                INSERT OR IGNORE INTO feed_stats
                (id, fetched_candles, updated_at)
                VALUES (1, 0, 0)
            """)

    def add_candle(self, asset, candle, period=60):
        try:
            if candle.get("complete") is not True:
                return False

            timestamp = int(candle.get("time", candle.get("timestamp")))
            op = float(candle["open"])
            hi = float(candle["high"])
            lo = float(candle["low"])
            cl = float(candle["close"])

            if timestamp <= 0:
                return False

            if hi < max(op, cl, lo):
                return False

            if lo > min(op, cl, hi):
                return False

            with self.lock:
                with self._connect() as conn:
                    cursor = conn.execute("""
                        INSERT OR IGNORE INTO candles
                        (symbol, period, timestamp, open, high,
                         low, close, volume, complete)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
                    """, (
                        asset,
                        int(period),
                        timestamp,
                        op,
                        hi,
                        lo,
                        cl,
                        float(candle.get("volume", 0) or 0)
                    ))

                    inserted = cursor.rowcount > 0

                    if inserted:
                        conn.execute("""
                            UPDATE feed_stats
                            SET fetched_candles = fetched_candles + 1,
                                updated_at = ?
                            WHERE id=1
                        """, (int(time.time()),))

            return inserted

        except Exception:
            log.exception("Could not save candle: %s", asset)
            return False

    def add_tick(self, asset, price, timestamp=None, period=60):
        """
        Compatibility method.
        OTCFeed supplies completed OHLC candles, not live ticks.
        """
        return False

    def get_candles(
        self,
        asset,
        period=60,
        limit=300,
        completed_only=True
    ):
        try:
            query = """
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE symbol=? AND period=?
            """

            if completed_only:
                query += " AND complete=1"

            query += " ORDER BY timestamp DESC LIMIT ?"

            with self.lock:
                with self._connect() as conn:
                    rows = conn.execute(
                        query,
                        (asset, int(period), int(limit))
                    ).fetchall()

            rows.reverse()
            return rows

        except Exception:
            log.exception("Candle read failed: %s", asset)
            return []

    def current_candle(self, asset, period=60):
        # Free API does not provide a reliable live forming candle.
        return None

    def count(self):
        try:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT COUNT(*) FROM candles WHERE complete=1"
                ).fetchone()
            return int(row[0] or 0)
        except Exception:
            return 0

    def total_ticks(self):
        # Compatibility name used by the existing dashboard.
        try:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT fetched_candles FROM feed_stats WHERE id=1"
                ).fetchone()
            return int(row[0] or 0)
        except Exception:
            return 0

    def diagnostics(self):
        result = {}

        for pair in TARGET_PAIRS:
            rows = self.get_candles(pair, 60, 500, True)
            result[pair] = {
                "candles": len(rows),
                "latest_time": rows[-1][0] if rows else None
            }

        return result


class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=45,
        verbose=True,
        store=None,
        poll_seconds=None,
        **kwargs
    ):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])
        self.store = store or CandleStore()

        self.poll_seconds = max(
            120,
            int(poll_seconds or os.getenv(
                "OTCFEED_POLL_SECONDS", "120"
            ))
        )

        self.verbose = verbose

        self.client = MarketQX(
            assets=self.assets,
            periods=self.periods
        )

        self.connected = False
        self.running = False
        self.last_error = None
        self.last_poll = None
        self.last_success = None
        self.available_assets = []
        self.thread = None
        self.stop_event = threading.Event()

    def start(self):
        if self.running:
            return

        self.running = True
        self.stop_event.clear()

        self.thread = threading.Thread(
            target=self._worker,
            name="OTCFeedWorker",
            daemon=True
        )
        self.thread.start()

        log.info("OTCFeed worker started")

    def _worker(self):
        while not self.stop_event.is_set():
            try:
                if not self.client.connected:
                    if not self.client.connect():
                        self.connected = False
                        self.last_error = self.client.last_error
                        self.stop_event.wait(30)
                        continue

                available = set(
                    self.client.available_quotex_symbols()
                )

                self.available_assets = [
                    pair for pair in self.assets
                    if pair in available
                ]

                if not self.available_assets:
                    self.connected = False
                    self.last_error = (
                        "Requested pairs not found in OTCFeed "
                        "Quotex symbols: " + ", ".join(self.assets)
                    )
                    log.error(self.last_error)
                    self.stop_event.wait(120)
                    continue

                saved = 0
                failed = []

                for pair in self.available_assets:
                    if self.stop_event.is_set():
                        break

                    candles = self.client.load_history(
                        pair,
                        period=60,
                        limit=500
                    )

                    if self.client.last_error:
                        failed.append(pair)
                        continue

                    for candle in candles:
                        if self.store.add_candle(
                            pair,
                            candle,
                            period=60
                        ):
                            saved += 1

                self.last_poll = int(time.time())

                if failed:
                    self.last_error = (
                        "Candle fetch failed: " + ", ".join(failed)
                    )
                    self.connected = False
                else:
                    self.last_error = None
                    self.connected = True
                    self.last_success = self.last_poll

                log.info(
                    "OTCFeed poll complete. Pairs=%s Saved=%s",
                    len(self.available_assets),
                    saved
                )

                self.stop_event.wait(self.poll_seconds)

            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                log.exception("OTCFeed worker error")
                self.stop_event.wait(30)

    def status(self):
        client_status = self.client.status()

        return {
            "running": self.running,
            "connected": self.connected,
            "last_error": self.last_error,
            "last_poll": self.last_poll,
            "last_success": self.last_success,
            "poll_seconds": self.poll_seconds,
            "data_mode": "FREE_PLAN_DELAYED_DATA",
            "available_assets": self.available_assets,
            "client": client_status,
            "store": self.store.diagnostics()
        }

    def stop(self):
        self.running = False
        self.stop_event.set()
        self.connected = False

        try:
            self.client.close()
        except Exception:
            pass

    def close(self):
        self.stop()