#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import sqlite3
import threading
import logging
from collections import defaultdict

from market_qx_candles import MarketQX

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")
TARGET_PAIRS = ("USDBDT_otc", "AUDCHF_otc")
PERIODS = [60]

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("CandleStore")


class CandleStore:
    def __init__(self, path=DB_PATH):
        self.path = path
        self.lock = threading.RLock()
        self.current = {}
        self._initialize()

    def _connect(self):
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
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
            con.commit()

    def add_tick(self, asset, timestamp, price):
        asset = str(asset)
        timestamp = int(float(timestamp))
        price = float(price)

        if not asset.endswith("_otc"):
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
                    candle["high"] = max(candle["high"], price)
                    candle["low"] = min(candle["low"], price)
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

    def _save(self, asset, period, c):
        with self._connect() as con:
            con.execute("""
                INSERT OR REPLACE INTO candles
                (asset, period, timestamp, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                asset, period, c["timestamp"],
                c["open"], c["high"], c["low"],
                c["close"], c["volume"]
            ))
            con.commit()

    def get_candles(self, asset, period=60, limit=300,
                    completed_only=True):
        with self._connect() as con:
            rows = con.execute("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY timestamp DESC LIMIT ?
            """, (asset, period, limit)).fetchall()

        rows.reverse()
        result = [tuple(row) for row in rows]

        if not completed_only:
            with self.lock:
                c = self.current.get((asset, period))
                if c:
                    result.append((
                        c["timestamp"], c["open"], c["high"],
                        c["low"], c["close"], c["volume"]
                    ))
        return result

    def count(self):
        with self._connect() as con:
            row = con.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()
        return int(row[0])

    def total_ticks(self):
        with self.lock:
            return sum(
                c["volume"] for c in self.current.values()
            )


class MultiFeed:
    def __init__(self, assets=None, periods=None,
                 wait_instruments=75, verbose=True):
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
            target=self._worker, daemon=True
        )
        self.thread.start()

    def _on_tick(self, asset, ts, price, direction=0):
        if self.store:
            self.store.add_tick(asset, ts, price)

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
                self.connected = self.client.connected

                if not self.connected:
                    raise RuntimeError("MarketQX connection failed")

                for asset in self.assets:
                    for period in self.periods:
                        self.client.follow(asset, period)

                while self.running and self.client.connected:
                    time.sleep(1)

            except Exception as exc:
                log.exception("Feed error: %s", exc)
                self.connected = False

            finally:
                if self.client:
                    self.client.close()
                self.client = None

            if self.running:
                time.sleep(10)

    def stop(self):
        self.running = False
        if self.client:
            self.client.close()