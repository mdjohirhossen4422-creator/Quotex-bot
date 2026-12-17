#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - MARKETQX LIVE FEED + CANDLE STORE
M1 OTC market data receiver.
Signal only. No broker login. No auto trading.
"""

from __future__ import annotations

import os
import json
import time
import ssl
import base64
import sqlite3
import threading
import traceback

from collections import defaultdict
from typing import Optional

from market_qx_candles import MarketQX, CandleBuilder


PERIODS = [60]
TIMEFRAMES = [(60, "1m")]

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")


# ============================================================
# SQLITE CANDLE STORE
# ============================================================

class CandleStore:

    def __init__(self, path=DB_PATH):
        self.path = path
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)

        self.lock = threading.RLock()
        self.db = sqlite3.connect(
            path,
            check_same_thread=False,
            timeout=30
        )

        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")

        self.db.execute("""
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

        self.db.execute("""
            CREATE TABLE IF NOT EXISTS ticks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                asset TEXT NOT NULL,
                timestamp REAL NOT NULL,
                price REAL NOT NULL
            )
        """)

        self.db.commit()

    def save_candle(self, asset, period, candle):
        if isinstance(candle, dict):
            ts = int(candle.get("timestamp", candle.get("time", 0)))
            o = candle.get("open")
            h = candle.get("high")
            l = candle.get("low")
            c = candle.get("close")
            v = candle.get("volume", 0)
        else:
            return False

        if not ts or None in (o, h, l, c):
            return False

        with self.lock:
            self.db.execute("""
                INSERT OR REPLACE INTO candles
                (asset, period, timestamp, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                str(asset), int(period), int(ts),
                float(o), float(h), float(l), float(c), float(v or 0)
            ))
            self.db.commit()

        return True

    def add_tick(self, asset, timestamp, price):
        with self.lock:
            self.db.execute("""
                INSERT INTO ticks(asset, timestamp, price)
                VALUES (?, ?, ?)
            """, (str(asset), float(timestamp), float(price)))
            self.db.commit()

    def get_candles(self, asset, period=60, limit=200):
        with self.lock:
            rows = self.db.execute("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY timestamp DESC LIMIT ?
            """, (str(asset), int(period), int(limit))).fetchall()

        rows.reverse()

        return [
            {
                "timestamp": r[0],
                "open": r[1],
                "high": r[2],
                "low": r[3],
                "close": r[4],
                "volume": r[5]
            }
            for r in rows
        ]

    def get_assets(self):
        with self.lock:
            rows = self.db.execute(
                "SELECT DISTINCT asset FROM candles ORDER BY asset"
            ).fetchall()

        return [r[0] for r in rows]

    @property
    def assets(self):
        return self.get_assets()

    @property
    def ticks(self):
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM ticks"
            ).fetchone()[0]

    @property
    def tick_count(self):
        return self.ticks

    @property
    def total(self):
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

    @property
    def candles(self):
        return self.total

    def count(self):
        return {
            "ticks": self.ticks,
            "candles": self.total
        }

    def series(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)

    def close(self):
        with self.lock:
            self.db.close()


# ============================================================
# MARKETQX MULTI OTC FEED
# ============================================================

class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=75,
        verbose=False,
        retry_seconds=12,
        **kwargs
    ):

        self.requested_assets = assets
        self.periods = periods or [60]
        self.store = store or CandleStore()

        self.wait_instruments = wait_instruments
        self.verbose = verbose
        self.retry_seconds = retry_seconds

        self.lock = threading.RLock()
        self.stop_event = threading.Event()

        self.assets = []
        self.ticks = 0
        self.candles = 0

        self.connection = "STARTING"
        self.connected = False
        self.error = None

        self.builders = {}
        self.qx = None

        self.thread = threading.Thread(
            target=self._supervise,
            daemon=True
        )
        self.thread.start()

    # --------------------------------------------------------

    def log(self, *args):
        if self.verbose:
            print("[MARKETQX]", *args, flush=True)

    # --------------------------------------------------------

    def status(self):

        with self.lock:
            return {
                "connection": self.connection,
                "connected": self.connected,
                "pair_count": len(self.assets),
                "assets": list(self.assets),
                "ticks": self.ticks,
                "candles": self.candles,
                "database_ticks": self.store.ticks,
                "database_candles": self.store.total,
                "error": self.error
            }

    # --------------------------------------------------------

    def _is_otc(self, instrument):

        if isinstance(instrument, dict):
            name = str(
                instrument.get("name")
                or instrument.get("symbol")
                or instrument.get("active")
                or ""
            )
            kind = str(
                instrument.get("type")
                or instrument.get("category")
                or ""
            )
        else:
            name = str(instrument)
            kind = ""

        return (
            name.lower().endswith("_otc")
            or "otc" in kind.lower()
        )

    # --------------------------------------------------------

    def _instrument_name(self, item):

        if isinstance(item, dict):
            return str(
                item.get("name")
                or item.get("symbol")
                or item.get("active")
                or ""
            )

        return str(item)

    # --------------------------------------------------------

    def _discover_assets(self, instruments):

        found = []

        if isinstance(instruments, dict):
            instruments = list(instruments.values())

        for item in instruments or []:
            if self._is_otc(item):
                name = self._instrument_name(item)

                if name:
                    found.append(name)

        if self.requested_assets:
            wanted = {
                str(x).upper()
                for x in self.requested_assets
            }

            found = [
                x for x in found
                if x.upper() in wanted
            ]

        return sorted(set(found))

    # --------------------------------------------------------

    def _on_tick(self, *args, **kwargs):

        try:
            if kwargs:
                asset = kwargs.get("asset") or kwargs.get("symbol")
                timestamp = kwargs.get("timestamp") or kwargs.get("time")
                price = kwargs.get("price")

            elif len(args) >= 3:
                asset, timestamp, price = args[:3]

            else:
                return

            if not asset or timestamp is None or price is None:
                return

            asset = str(asset)
            timestamp = float(timestamp)
            price = float(price)

            if asset not in self.assets:
                return

            with self.lock:
                self.ticks += 1

            self.store.add_tick(asset, timestamp, price)

        except Exception as exc:
            self.log("TICK ERROR:", exc)

    # --------------------------------------------------------

    def _on_closed(self, *args, **kwargs):

        try:
            candle = kwargs.get("candle")

            if candle is None and args:
                candle = args[-1]

            if not isinstance(candle, dict):
                return

            asset = (
                candle.get("asset")
                or candle.get("symbol")
                or kwargs.get("asset")
            )

            if not asset:
                return

            for period in self.periods:
                if self.store.save_candle(asset, period, candle):
                    with self.lock:
                        self.candles += 1

                    self.log("M1 CANDLE SAVED:", asset)

        except Exception as exc:
            self.log("CANDLE ERROR:", exc)

    # --------------------------------------------------------

    def _connect_once(self):

        self.connection = "CONNECTING"
        self.connected = False

        self.log("Connecting to MarketQX...")

        qx = MarketQX()

        self.qx = qx

        # MarketQX implementation manages its own
        # websocket connection and subscription callbacks.
        qx.connect()

        deadline = time.time() + self.wait_instruments
        instruments = None

        while time.time() < deadline and not self.stop_event.is_set():

            instruments = getattr(qx, "instruments", None)

            if callable(instruments):
                instruments = instruments()

            if instruments:
                break

            time.sleep(1)

        if not instruments:
            raise RuntimeError("MarketQX instrument list is empty")

        selected = self._discover_assets(instruments)

        if not selected:
            raise RuntimeError("No OTC instruments found")

        with self.lock:
            self.assets = selected

        self.log("OTC PAIRS:", len(selected))

        # The MarketQX package is responsible for actual
        # subscriptions and candle callbacks.
        #
        # Do not invent callback APIs: verify that the installed
        # market_qx_candles package exposes the expected methods.

        if hasattr(qx, "on_tick"):
            qx.on_tick(self._on_tick)

        if hasattr(qx, "on_candle"):
            qx.on_candle(self._on_closed)

        if hasattr(qx, "subscribe"):
            qx.subscribe(selected, periods=self.periods)

        elif hasattr(qx, "follow"):
            for asset in selected:
                qx.follow(asset)

        else:
            raise RuntimeError(
                "Installed MarketQX package has no known subscribe/follow method"
            )

        self.connected = True
        self.connection = "CONNECTED"
        self.error = None

        self.log("MARKETQX CONNECTED")

        while not self.stop_event.is_set():

            alive = getattr(qx, "connected", True)

            if callable(alive):
                alive = alive()

            if alive is False:
                raise RuntimeError("MarketQX connection lost")

            time.sleep(2)

    # --------------------------------------------------------

    def _supervise(self):

        while not self.stop_event.is_set():

            try:
                self._connect_once()

            except Exception as exc:

                self.connected = False
                self.connection = "RECONNECTING"
                self.error = (
                    str(exc) + "\n" + traceback.format_exc()
                )

                self.log("FEED ERROR:", exc)

            if self.stop_event.wait(self.retry_seconds):
                break

        self.connection = "STOPPED"
        self.connected = False

    # --------------------------------------------------------

    def get_candles(self, asset, period=60, limit=200):
        return self.store.get_candles(asset, period, limit)

    # --------------------------------------------------------

    def close(self):

        self.stop_event.set()
        self.connection = "STOPPING"

        try:
            if self.qx and hasattr(self.qx, "close"):
                self.qx.close()
        except Exception:
            pass

        self.connected = False