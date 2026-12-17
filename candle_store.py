#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - CANDLE STORE + MARKETQX LIVE FEED
M1 OTC live ticks, historical candles and SQLite storage.

Uses the user's existing market_qx_candles.py.
Signal only. No broker login. No auto trading.
"""

from __future__ import annotations

import os
import time
import sqlite3
import threading
import traceback

from collections import defaultdict

from market_qx_candles import MarketQX, CandleBuilder


# =========================================================
# CONFIG
# =========================================================

DB_PATH = os.getenv("CANDLE_DB", "data/candles.db")

PERIODS = [60]

DEFAULT_RETRY_SECONDS = 12

DEFAULT_WAIT_INSTRUMENTS = 75

MAX_CANDLES_PER_ASSET = 1200


# =========================================================
# CANDLE STORE - SQLITE
# =========================================================

class CandleStore:

    def __init__(self, path=DB_PATH):

        self.path = path

        os.makedirs(
            os.path.dirname(path) or ".",
            exist_ok=True
        )

        self.lock = threading.RLock()

        self.db = sqlite3.connect(
            path,
            check_same_thread=False,
            timeout=30
        )

        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA busy_timeout=30000")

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

        self.db.execute("""
            CREATE INDEX IF NOT EXISTS idx_candles_asset_time
            ON candles(asset, period, timestamp)
        """)

        self.db.execute("""
            CREATE INDEX IF NOT EXISTS idx_ticks_asset_time
            ON ticks(asset, timestamp)
        """)

        self.db.commit()

    # -----------------------------------------------------

    def save_candle(self, asset, period, candle):

        try:

            if isinstance(candle, dict):

                ts = (
                    candle.get("timestamp")
                    or candle.get("time")
                    or candle.get("ts")
                )

                o = candle.get("open")
                h = candle.get("high")
                l = candle.get("low")
                c = candle.get("close")
                volume = candle.get("volume", 0)

            elif isinstance(candle, (list, tuple)) and len(candle) >= 5:

                # CandleBuilder format:
                # [timestamp, open, close, high, low]

                ts = candle[0]
                o = candle[1]
                c = candle[2]
                h = candle[3]
                l = candle[4]
                volume = 0

            else:
                return False

            ts = int(float(ts))
            o = float(o)
            h = float(h)
            l = float(l)
            c = float(c)
            volume = float(volume or 0)

            if ts <= 0 or min(o, h, l, c) <= 0:
                return False

            if h < max(o, c, l):
                return False

            if l > min(o, c, h):
                return False

            with self.lock:

                self.db.execute("""
                    INSERT OR REPLACE INTO candles
                    (
                        asset, period, timestamp,
                        open, high, low, close, volume
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    str(asset),
                    int(period),
                    ts,
                    o,
                    h,
                    l,
                    c,
                    volume
                ))

                self.db.commit()

            return True

        except (TypeError, ValueError, OverflowError):
            return False

    # -----------------------------------------------------

    def add_tick(self, asset, timestamp, price):

        try:

            timestamp = float(timestamp)
            price = float(price)

            if timestamp <= 0 or price <= 0:
                return False

            with self.lock:

                self.db.execute("""
                    INSERT INTO ticks(asset, timestamp, price)
                    VALUES (?, ?, ?)
                """, (
                    str(asset),
                    timestamp,
                    price
                ))

                self.db.commit()

            return True

        except (TypeError, ValueError, OverflowError):
            return False

    # -----------------------------------------------------

    def get_candles(self, asset, period=60, limit=200):

        with self.lock:

            rows = self.db.execute("""
                SELECT timestamp, open, high, low, close, volume
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY timestamp DESC
                LIMIT ?
            """, (
                str(asset),
                int(period),
                int(limit)
            )).fetchall()

        rows.reverse()

        return [
            {
                "timestamp": row[0],
                "open": row[1],
                "high": row[2],
                "low": row[3],
                "close": row[4],
                "volume": row[5]
            }
            for row in rows
        ]

    # -----------------------------------------------------

    def get_assets(self):

        with self.lock:

            rows = self.db.execute("""
                SELECT DISTINCT asset
                FROM candles
                ORDER BY asset
            """).fetchall()

        return [row[0] for row in rows]

    # -----------------------------------------------------

    @property
    def assets(self):
        return self.get_assets()

    # -----------------------------------------------------

    @property
    def ticks(self):

        with self.lock:

            row = self.db.execute(
                "SELECT COUNT(*) FROM ticks"
            ).fetchone()

        return int(row[0] or 0)

    @property
    def tick_count(self):
        return self.ticks

    # -----------------------------------------------------

    @property
    def total(self):

        with self.lock:

            row = self.db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()

        return int(row[0] or 0)

    @property
    def candles(self):
        return self.total

    # -----------------------------------------------------

    def count(self):

        return {
            "ticks": self.ticks,
            "candles": self.total,
            "assets": len(self.assets)
        }

    # -----------------------------------------------------

    def series(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)

    # -----------------------------------------------------

    def close(self):

        with self.lock:
            self.db.close()


# =========================================================
# MARKETQX MULTI-FEED
# =========================================================

class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=DEFAULT_WAIT_INSTRUMENTS,
        verbose=False,
        retry_seconds=DEFAULT_RETRY_SECONDS,
        ssid="",
        host=MarketQX.HOST,
        origin=MarketQX.ORIGIN,
        proxy="",
        **kwargs
    ):

        self.requested_assets = assets

        self.periods = [
            int(p) for p in (periods or PERIODS)
        ]

        self.store = store or CandleStore()

        self.wait_instruments = float(wait_instruments)
        self.retry_seconds = float(retry_seconds)

        self.verbose = bool(verbose)

        self.ssid = ssid or os.getenv("QX_SSID", "")
        self.host = host
        self.origin = origin
        self.proxy = proxy

        self.lock = threading.RLock()
        self.stop_event = threading.Event()

        self.connection = "STARTING"
        self.connected = False

        self.assets = []
        self.ticks = 0
        self.candles = 0

        self.error = None
        self.last_tick_time = None
        self.last_candle_time = None

        self.qx = None
        self.builders = {}

        self._history_imported = defaultdict(set)

        # Constructor starts its own background worker.
        # Dashboard must NOT call feed.run().

        self.thread = threading.Thread(
            target=self._supervise,
            daemon=True,
            name="marketqx-multifeed"
        )

        self.thread.start()

    # -----------------------------------------------------

    def log(self, *args):

        if self.verbose:

            print(
                "[QX MULTIFEED]",
                *args,
                flush=True
            )

    # -----------------------------------------------------

    @staticmethod
    def _symbol_info(symbol, info):

        name = str(symbol)
        extra = ""

        if isinstance(info, dict):

            name = str(
                info.get("symbol")
                or info.get("name")
                or info.get("active")
                or symbol
            )

            extra = " ".join([
                str(info.get("type", "")),
                str(info.get("category", "")),
                str(info.get("name", ""))
            ])

        return name.strip(), extra.lower()

    # -----------------------------------------------------

    def _is_otc(self, symbol, info):

        name, extra = self._symbol_info(symbol, info)

        return (
            name.lower().endswith("_otc")
            or "otc" in extra
        )

    # -----------------------------------------------------

    def _discover_assets(self, instruments):

        found = []

        if isinstance(instruments, dict):

            iterator = instruments.items()

        elif isinstance(instruments, list):

            iterator = []

            for row in instruments:

                if isinstance(row, dict):

                    symbol = (
                        row.get("symbol")
                        or row.get("name")
                        or row.get("active")
                    )

                    if symbol:
                        iterator.append((symbol, row))

                elif isinstance(row, (list, tuple)) and len(row) > 1:

                    symbol = str(row[1])

                    info = {
                        "id": row[0],
                        "symbol": symbol,
                        "name": row[2] if len(row) > 2 else "",
                        "type": row[3] if len(row) > 3 else ""
                    }

                    iterator.append((symbol, info))

        else:
            iterator = []

        for symbol, info in iterator:

            name, _ = self._symbol_info(symbol, info)

            if not name:
                continue

            if self._is_otc(name, info):
                found.append(name)

        found = sorted(set(found))

        if self.requested_assets:

            wanted = {
                str(x).strip().upper()
                for x in self.requested_assets
            }

            found = [
                asset for asset in found
                if asset.upper() in wanted
            ]

        return found

    # -----------------------------------------------------

    def _on_tick(self, asset, timestamp, price, direction=0):

        try:

            asset = str(asset)

            if asset not in self.assets:
                return

            timestamp = float(timestamp)
            price = float(price)

            if timestamp <= 0 or price <= 0:
                return

            saved = self.store.add_tick(
                asset,
                timestamp,
                price
            )

            if saved:

                with self.lock:

                    self.ticks += 1
                    self.last_tick_time = timestamp

            # Update M1 candle builder.
            for period in self.periods:

                key = (asset, period)

                builder = self.builders.get(key)

                if builder is None:
                    continue

                builder.add(timestamp, price)

        except Exception as exc:

            self.log("TICK ERROR:", repr(exc))

    # -----------------------------------------------------

    def _on_closed_candle(self, asset, period, candle):

        try:

            saved = self.store.save_candle(
                asset,
                period,
                candle
            )

            if saved:

                with self.lock:

                    self.candles += 1
                    self.last_candle_time = time.time()

                self.log(
                    "M1 CANDLE SAVED:",
                    asset,
                    candle[0]
                )

        except Exception as exc:

            self.log(
                "CANDLE SAVE ERROR:",
                asset,
                repr(exc)
            )

    # -----------------------------------------------------

    def _create_builders(self):

        self.builders = {}

        for asset in self.assets:

            for period in self.periods:

                key = (asset, period)

                self.builders[key] = CandleBuilder(
                    period,
                    on_closed=lambda candle,
                    a=asset,
                    p=period:
                    self._on_closed_candle(a, p, candle),
                    maxlen=MAX_CANDLES_PER_ASSET
                )

    # -----------------------------------------------------

    def _import_history(self):

        qx = self.qx

        if qx is None:
            return

        history = getattr(qx, "history", {})

        if not isinstance(history, dict):
            return

        for asset, rows in list(history.items()):

            if asset not in self.assets:
                continue

            if not isinstance(rows, list):
                continue

            for row in rows:

                if not isinstance(row, (list, tuple)) or len(row) < 5:
                    continue

                try:

                    timestamp = int(float(row[0]))

                    if timestamp in self._history_imported[asset]:
                        continue

                    # CandleBuilder / MarketQX format:
                    # [timestamp, open, close, high, low]

                    candle = {
                        "timestamp": timestamp,
                        "open": float(row[1]),
                        "close": float(row[2]),
                        "high": float(row[3]),
                        "low": float(row[4]),
                        "volume": 0
                    }

                    for period in self.periods:

                        saved = self.store.save_candle(
                            asset,
                            period,
                            candle
                        )

                        if saved:
                            self._history_imported[asset].add(timestamp)

                except (TypeError, ValueError, OverflowError):
                    continue

    # -----------------------------------------------------

    def _connect_once(self):

        self.connection = "CONNECTING"
        self.connected = False

        self.log("Connecting to MarketQX...")

        qx = MarketQX(
            ssid=self.ssid,
            host=self.host,
            origin=self.origin,
            verbose=self.verbose,
            proxy=self.proxy
        )

        self.qx = qx

        # Register callback before following assets.
        qx.on_tick(self._on_tick)

        qx.connect(
            wait_instruments=self.wait_instruments
        )

        if not qx.connected:
            raise RuntimeError("MarketQX WebSocket is not connected")

        if not qx.instruments:
            raise RuntimeError(
                "MarketQX instrument list is empty"
            )

        selected = self._discover_assets(
            qx.instruments
        )

        if not selected:
            raise RuntimeError(
                "No OTC instruments found in MarketQX list"
            )

        with self.lock:
            self.assets = selected

        self._create_builders()

        self.log(
            "OTC PAIRS DISCOVERED:",
            len(self.assets)
        )

        # Subscribe to all discovered OTC instruments.
        for asset in self.assets:

            if self.stop_event.is_set():
                break

            qx.follow(
                asset,
                period=self.periods[0]
            )

            time.sleep(0.02)

        # Request historical M1 candles.
        for asset in self.assets:

            if self.stop_event.is_set():
                break

            qx.load_history(
                asset,
                period=self.periods[0],
                offset=0
            )

            time.sleep(0.05)

        self.connected = True
        self.connection = "CONNECTED"
        self.error = None

        self.log(
            "MARKETQX FEED CONNECTED:",
            len(self.assets),
            "pairs"
        )

        # Keep the connection alive and import history responses.
        while not self.stop_event.wait(2):

            if not qx.connected:
                raise RuntimeError(
                    "MarketQX WebSocket disconnected"
                )

            self._import_history()

    # -----------------------------------------------------

    def _supervise(self):

        while not self.stop_event.is_set():

            try:

                self._connect_once()

            except Exception as exc:

                self.connected = False
                self.connection = "RECONNECTING"

                self.error = (
                    str(exc)
                    + "\n"
                    + traceback.format_exc()
                )

                self.log(
                    "FEED ERROR:",
                    repr(exc)
                )

            finally:

                self.connected = False

                old_qx = self.qx
                self.qx = None

                if old_qx is not None:

                    try:
                        old_qx.close()
                    except Exception:
                        pass

            if self.stop_event.wait(self.retry_seconds):
                break

        self.connection = "STOPPED"
        self.connected = False

    # -----------------------------------------------------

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
                "last_tick_time": self.last_tick_time,
                "last_candle_time": self.last_candle_time,
                "error": self.error
            }

    # -----------------------------------------------------

    def get_candles(self, asset, period=60, limit=200):

        return self.store.get_candles(
            asset,
            period,
            limit
        )

    # -----------------------------------------------------

    def close(self):

        self.connection = "STOPPING"
        self.stop_event.set()

        qx = self.qx

        if qx is not None:

            try:
                qx.close()
            except Exception:
                pass

        self.connected = False

        self.log("Feed stopped.")


# =========================================================
# END
# =========================================================