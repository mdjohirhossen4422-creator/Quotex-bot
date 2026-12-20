#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import threading
import logging

from market_qx_candles import MarketQX

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

# আপাতত আগের দুটি OTC pair রাখা হয়েছে।
TARGET_PAIRS = (
    "USDBDT_otc",
    "AUDCHF_otc",
)

PERIODS = (60,)

log = logging.getLogger("CandleStore")


class CandleStore:

    def __init__(self, path=DB_PATH):
        self.path = path
        self.lock = threading.RLock()
        self.current = {}
        self._initialize()

    def _connect(self):
        folder = os.path.dirname(self.path) or "."
        os.makedirs(folder, exist_ok=True)

        con = sqlite3.connect(self.path, timeout=30)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    def _initialize(self):
        with self._connect() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    asset TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume INTEGER DEFAULT 0,
                    PRIMARY KEY(asset, period, timestamp)
                )
            """)

    def add_tick(self, asset, timestamp, price):
        asset = str(asset)
        timestamp = int(float(timestamp))
        price = float(price)

        if not asset.endswith("_otc") or price <= 0:
            return

        with self.lock:
            for period in PERIODS:

                bucket = timestamp - (timestamp % period)
                key = (asset, period)
                candle = self.current.get(key)

                if candle is None:
                    self.current[key] = {
                        "timestamp": bucket,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "volume": 1
                    }
                    continue

                if bucket == candle["timestamp"]:
                    candle["high"] = max(
                        candle["high"], price
                    )
                    candle["low"] = min(
                        candle["low"], price
                    )
                    candle["close"] = price
                    candle["volume"] += 1

                elif bucket > candle["timestamp"]:
                    self._save(asset, period, candle)

                    self.current[key] = {
                        "timestamp": bucket,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "volume": 1
                    }

    def _save(self, asset, period, candle):
        with self._connect() as con:
            con.execute("""
                INSERT OR REPLACE INTO candles
                (
                    asset, period, timestamp,
                    open, high, low, close, volume
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                asset,
                period,
                candle["timestamp"],
                candle["open"],
                candle["high"],
                candle["low"],
                candle["close"],
                candle["volume"]
            ))

    def get_candles(
        self,
        asset,
        period=60,
        limit=300,
        completed_only=True
    ):
        with self._connect() as con:
            rows = con.execute("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (asset, period, limit)).fetchall()

        rows.reverse()
        result = [tuple(row) for row in rows]

        if not completed_only:
            with self.lock:
                candle = self.current.get((asset, period))

                if candle:
                    result = [
                        row for row in result
                        if int(row[0]) != candle["timestamp"]
                    ]

                    result.append((
                        candle["timestamp"],
                        candle["open"],
                        candle["high"],
                        candle["low"],
                        candle["close"],
                        candle["volume"]
                    ))

        return result[-limit:]

    def current_candle(self, asset, period=60):
        with self.lock:
            candle = self.current.get((asset, period))
            return dict(candle) if candle else None

    def count(self):
        with self._connect() as con:
            row = con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()

        return int(row[0])

    def total_ticks(self):
        with self.lock:
            return sum(
                candle["volume"]
                for candle in self.current.values()
            )


class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=45,
        verbose=True
    ):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or PERIODS)
        self.wait_instruments = wait_instruments
        self.verbose = verbose

        self.store = None
        self.client = None
        self.thread = None
        self.running = False
        self.connected = False

    def start(self, store):
        self.store = store

        if self.running:
            return

        self.running = True

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True
        )
        self.thread.start()

    def _on_tick(self, asset, timestamp, price, direction=0):
        if self.store:
            self.store.add_tick(asset, timestamp, price)

    def _worker(self):

        while self.running:

            try:
                self.client = MarketQX(
                    ssid=os.getenv("QX_SSID", ""),
                    verbose=self.verbose
                )

                self.client.on_tick(self._on_tick)

                self.client.connect(
                    wait_instruments=self.wait_instruments
                )

                if not self.client.connected:
                    raise RuntimeError(
                        "MarketQX WebSocket did not connect"
                    )

                self.connected = True

                for asset in self.assets:
                    for period in self.periods:
                        self.client.follow(asset, period)

                log.info(
                    "Feed connected. Subscriptions requested: %s",
                    self.assets
                )

                while (
                    self.running
                    and self.client
                    and self.client.connected
                ):
                    time.sleep(1)

            except Exception as exc:
                log.exception("Market feed error: %s", exc)

            finally:
                self.connected = False

                if self.client:
                    try:
                        self.client.close()
                    except Exception:
                        pass

                self.client = None

            if self.running:
                time.sleep(10)

    def stop(self):
        self.running = False
        self.connected = False

        if self.client:
            self.client.close()