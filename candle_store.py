#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - MarketQX M1 candle feed
Stores normalized candles:
(timestamp, open, high, low, close, volume)
"""

import os
import time
import sqlite3
import threading
import traceback

from collections import defaultdict

TARGET_PAIRS = (
    "USDBDT_otc",
    "AUDCHF_otc",
)

PERIOD = 60


class CandleStore:

    def __init__(self, db_path=None):
        self.db_path = db_path or os.getenv(
            "CANDLE_DB", "data/candles.db"
        )

        folder = os.path.dirname(self.db_path)
        if folder:
            os.makedirs(folder, exist_ok=True)

        self.lock = threading.RLock()
        self.current = {}

        self._init_db()

    def _connect(self):
        connection = sqlite3.connect(
            self.db_path,
            timeout=30,
            check_same_thread=False
        )
        connection.execute("PRAGMA journal_mode=WAL")
        return connection

    def _init_db(self):
        with self._connect() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS candles (
                    asset TEXT NOT NULL,
                    period INTEGER NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL DEFAULT 0,
                    PRIMARY KEY(asset, period, timestamp)
                )
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS idx_candles_asset_time
                ON candles(asset, period, timestamp)
            """)

    @staticmethod
    def _timestamp_seconds(value):
        value = float(value)

        # Convert milliseconds to seconds.
        if value > 100000000000:
            value /= 1000

        return int(value)

    def add_tick(self, asset, price, timestamp=None):
        if asset not in TARGET_PAIRS:
            return False

        try:
            price = float(price)
            if price <= 0:
                return False

            timestamp = self._timestamp_seconds(
                timestamp or time.time()
            )
            bucket = (timestamp // PERIOD) * PERIOD

            key = (asset, PERIOD)

            with self.lock:
                candle = self.current.get(key)

                if candle is None:
                    candle = {
                        "timestamp": bucket,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "volume": 1,
                    }
                    self.current[key] = candle

                elif bucket == candle["timestamp"]:
                    candle["high"] = max(candle["high"], price)
                    candle["low"] = min(candle["low"], price)
                    candle["close"] = price
                    candle["volume"] += 1

                elif bucket > candle["timestamp"]:
                    self._save(asset, candle)

                    candle = {
                        "timestamp": bucket,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "volume": 1,
                    }
                    self.current[key] = candle

                else:
                    # Ignore old/out-of-order ticks.
                    return False

            return True

        except Exception:
            traceback.print_exc()
            return False

    def _save(self, asset, candle):
        with self._connect() as db:
            db.execute("""
                INSERT OR REPLACE INTO candles
                (asset, period, timestamp, open, high, low,
                 close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                asset,
                PERIOD,
                candle["timestamp"],
                candle["open"],
                candle["high"],
                candle["low"],
                candle["close"],
                candle["volume"],
            ))

    def get_candles(
        self,
        asset,
        limit=300,
        period=60,
        completed_only=True
    ):
        now_bucket = (int(time.time()) // period) * period

        with self._connect() as db:
            rows = db.execute("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (asset, period, int(limit))).fetchall()

        rows.reverse()

        if completed_only:
            rows = [r for r in rows if r[0] < now_bucket]

        return rows

    def count(self, asset=None):
        with self._connect() as db:
            if asset:
                row = db.execute(
                    "SELECT COUNT(*) FROM candles WHERE asset=?",
                    (asset,)
                ).fetchone()
            else:
                row = db.execute(
                    "SELECT COUNT(*) FROM candles"
                ).fetchone()

        return int(row[0] or 0)

    def latest_tick_time(self):
        with self.lock:
            values = [
                c["timestamp"] for c in self.current.values()
            ]
        return max(values) if values else 0


class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=75,
        verbose=True,
        retry_seconds=15,
    ):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])
        self.store = store or CandleStore()
        self.wait_instruments = wait_instruments
        self.verbose = verbose
        self.retry_seconds = retry_seconds

        self.running = False
        self.connected = False
        self.last_tick = 0
        self.error = ""
        self.client = None
        self.thread = None

    def _log(self, message):
        if self.verbose:
            print("[QX FEED]", message, flush=True)

    def _on_tick(self, *args, **kwargs):
        """
        MarketQX callback format:
        callback(asset, timestamp, price, direction)
        """
        try:
            if len(args) >= 3:
                asset = args[0]
                timestamp = args[1]
                price = args[2]
            else:
                asset = kwargs.get("asset")
                timestamp = kwargs.get("timestamp", kwargs.get("ts"))
                price = kwargs.get("price")

            if not asset or price is None:
                return

            if self.store.add_tick(asset, price, timestamp):
                self.last_tick = int(time.time())

        except Exception as exc:
            self.error = str(exc)
            self._log("Tick error: " + str(exc))

    def start(self):
        if self.running:
            return

        self.running = True
        self.thread = threading.Thread(
            target=self._worker,
            daemon=True
        )
        self.thread.start()

    def stop(self):
        self.running = False

        try:
            if self.client and hasattr(self.client, "disconnect"):
                self.client.disconnect()
        except Exception:
            pass

    def _worker(self):
        while self.running:
            try:
                from market_qx_candles import MarketQX

                ssid = os.getenv("QX_SSID", "").strip()

                self._log("Connecting to MarketQX...")

                self.client = MarketQX(
                    ssid=ssid,
                    verbose=self.verbose
                )

                self.client.on_tick(self._on_tick)
                self.client.connect(
                    wait_instruments=self.wait_instruments
                )

                for asset in self.assets:
                    if not self.running:
                        break

                    self.client.follow(asset, period=PERIOD)
                    self._log("Following " + asset)

                self.connected = True
                self.error = ""
                self._log("Feed connected")

                while self.running:
                    time.sleep(2)

                    if (
                        self.last_tick
                        and time.time() - self.last_tick > 120
                    ):
                        self._log("No tick received for 120 seconds")

            except Exception as exc:
                self.connected = False
                self.error = str(exc)
                self._log("Connection error: " + str(exc))
                traceback.print_exc()

            finally:
                self.connected = False

                try:
                    if self.client and hasattr(
                        self.client, "disconnect"
                    ):
                        self.client.disconnect()
                except Exception:
                    pass

                self.client = None

            if self.running:
                time.sleep(self.retry_seconds)