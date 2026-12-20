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

TARGET_PAIRS = (
    "USDBDT_otc",
    "AUDCHF_otc",
)


class CandleStore:

    def __init__(self, path=None):
        self.path = path or DB_PATH

        folder = os.path.dirname(self.path)
        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self.init_db()

    def connect(self):
        con = sqlite3.connect(
            self.path,
            timeout=30
        )
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def init_db(self):

        with self.connect() as con:

            con.execute("""
                CREATE TABLE IF NOT EXISTS candles (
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
                CREATE TABLE IF NOT EXISTS feed_stats (
                    id INTEGER PRIMARY KEY,
                    ticks INTEGER DEFAULT 0,
                    updated INTEGER DEFAULT 0
                )
            """)

            con.execute("""
                INSERT OR IGNORE INTO feed_stats
                (id, ticks, updated)
                VALUES (1, 0, 0)
            """)

    def add_candle(self, pair, period, candle):

        if isinstance(candle, dict):

            ts = int(candle.get("time", 0))
            o = float(candle["open"])
            h = float(candle["high"])
            l = float(candle["low"])
            c = float(candle["close"])
            v = float(candle.get("volume", 0) or 0)

        else:

            ts, o, h, l, c = candle[:5]
            v = candle[5] if len(candle) > 5 else 0

            ts = int(ts)
            o, h, l, c = map(float, (o, h, l, c))
            v = float(v or 0)

        if ts <= 0:
            return

        with self.lock, self.connect() as con:

            con.execute("""
                INSERT OR REPLACE INTO candles
                (pair, period, ts, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                pair, int(period), ts,
                o, h, l, c, v
            ))

            con.execute("""
                UPDATE feed_stats
                SET ticks=ticks+1, updated=?
                WHERE id=1
            """, (int(time.time()),))

    def add_candles(self, pair, period, candles):

        for candle in candles:
            self.add_candle(pair, period, candle)

    def get_candles(
        self,
        pair,
        period=60,
        limit=300,
        completed_only=True
    ):

        with self.lock, self.connect() as con:

            rows = con.execute("""
                SELECT ts, open, high, low, close, volume
                FROM candles
                WHERE pair=? AND period=?
                ORDER BY ts DESC
                LIMIT ?
            """, (
                pair,
                int(period),
                int(limit)
            )).fetchall()

        return [
            tuple(row)
            for row in reversed(rows)
        ]

    def current_candle(self, pair, period=60):
        return None

    def count(self):

        with self.connect() as con:

            row = con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()

        return int(row[0])

    def total_ticks(self):

        with self.connect() as con:

            row = con.execute(
                "SELECT ticks FROM feed_stats WHERE id=1"
            ).fetchone()

        return int(row[0])

    def assets(self):
        return list(TARGET_PAIRS)


class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=45,
        verbose=True
    ):

        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])

        self.client = MarketQX()

        self.store = None
        self.connected = False
        self.running = False

        self.last_error = None
        self.last_poll = None
        self.last_event = None

        self.ticks_received = 0

        self.poll_seconds = max(
            60,
            int(os.getenv("OTCFEED_POLL_SECONDS", "120"))
        )

        self.stop_event = threading.Event()
        self.thread = None

    def start(self, store=None):

        if store is not None:
            self.store = store

        if self.store is None:
            raise ValueError(
                "MultiFeed.start(store) requires CandleStore"
            )

        if self.running:
            return

        self.running = True
        self.stop_event.clear()

        self.thread = threading.Thread(
            target=self.run,
            daemon=True,
            name="otcfeed-worker"
        )

        self.thread.start()

    def run(self):

        while not self.stop_event.is_set():

            try:

                if not self.client.connected:
                    self.client.connect()

                if not self.client.connected:

                    self.connected = False
                    self.last_error = self.client.last_error

                    self.stop_event.wait(30)
                    continue

                available = set(
                    self.client.available_quotex_symbols()
                )

                missing = [
                    p for p in self.assets
                    if p not in available
                ]

                if missing:

                    self.last_error = (
                        "Symbols unavailable: "
                        + ", ".join(missing)
                    )

                    log.error(self.last_error)

                for pair in self.assets:

                    if self.stop_event.is_set():
                        break

                    if pair not in available:
                        continue

                    candles = self.client.load_history(
                        pair,
                        limit=300
                    )

                    self.store.add_candles(
                        pair,
                        60,
                        candles
                    )

                    self.ticks_received += len(candles)

                    self.last_event = (
                        "Saved %s candles for %s"
                        % (len(candles), pair)
                    )

                self.connected = self.client.connected
                self.last_poll = int(time.time())

            except Exception as error:

                self.last_error = str(error)
                self.connected = False

                log.exception("Feed polling error")

                if "401" in str(error):
                    self.client.connected = False

            self.stop_event.wait(self.poll_seconds)

    def status(self):

        client_status = self.client.status()

        return {
            "connected": self.connected,
            "client": client_status,
            "transport_connected": self.connected,
            "ticks_received": self.ticks_received,
            "last_event": self.last_event,
            "last_error": (
                self.last_error
                or client_status.get("last_error")
            ),
            "last_poll": self.last_poll,
            "poll_seconds": self.poll_seconds,
            "provider": "OTCFeed REST"
        }

    def stop(self):

        self.stop_event.set()
        self.running = False
        self.client.close()