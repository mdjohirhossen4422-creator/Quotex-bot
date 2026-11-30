#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Quotex OTC Live Candle Store
MarketQX live tick -> M1 OHLC candles -> SQLite

Candle format:
[timestamp, open, close, high, low]

Signal-only system. No automatic trading.
"""

import os
import math
import sqlite3
import threading
from pathlib import Path

from market_qx_candles import MarketQX

try:
    from provenance import FEED_ID, classify_source
except ImportError:
    FEED_ID = "market-qx-live"

    def classify_source(symbol):
        return "live"


PERIODS = [60]
TIMEFRAMES = [(60, "1m")]
DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")


# --------------------------------------------------
# INSTRUMENT / OTC HELPERS
# --------------------------------------------------

def _text(value):
    if value is None:
        return ""
    return str(value).strip().lower()


def is_otc(symbol, info=None):
    """Detect OTC symbols using symbol and metadata."""

    info = info or {}

    if not isinstance(info, dict):
        info = {}

    symbol_text = _text(symbol)

    fields = [
        symbol_text,
        _text(info.get("symbol")),
        _text(info.get("name")),
        _text(info.get("type")),
        _text(info.get("category")),
        _text(info.get("market")),
        _text(info.get("description")),
    ]

    combined = " ".join(fields)

    # Common OTC naming formats:
    # EURUSD_otc
    # EURUSD-OTC
    # OTC_EURUSD
    # EUR/USD OTC
    return (
        "otc" in combined
        or symbol_text.endswith("_otc")
        or symbol_text.endswith("-otc")
        or symbol_text.startswith("otc_")
    )


def otc_assets(instruments):
    """Return sorted OTC symbols from an instrument dictionary."""

    if not isinstance(instruments, dict):
        return []

    result = []

    for symbol, info in instruments.items():
        if is_otc(symbol, info):
            result.append(str(symbol))

    return sorted(set(result))


def asset_catalog(instruments, assets=None):
    selected = (
        list(assets)
        if assets is not None
        else otc_assets(instruments)
    )

    groups = {}

    for symbol in selected:
        info = instruments.get(symbol, {})

        if isinstance(info, dict):
            category = (
                info.get("type")
                or info.get("category")
                or "OTC"
            )
        else:
            category = "OTC"

        category = str(category)
        groups.setdefault(category, []).append(symbol)

    return [
        {
            "type": category,
            "symbols": sorted(symbols),
        }
        for category, symbols in sorted(groups.items())
    ]


# --------------------------------------------------
# SQLITE CANDLE STORE
# --------------------------------------------------

class CandleStore:

    def __init__(self, path=DB_PATH):
        self.path = str(path)

        Path(self.path).parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.lock = threading.RLock()

        self.db = sqlite3.connect(
            self.path,
            check_same_thread=False,
            timeout=30,
        )

        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA busy_timeout=30000")

        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS candles (
            asset TEXT NOT NULL,
            period INTEGER NOT NULL,
            ts INTEGER NOT NULL,
            open REAL NOT NULL,
            close REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            source TEXT DEFAULT 'live',
            feed_id TEXT DEFAULT '',
            PRIMARY KEY(asset, period, ts)
        );

        CREATE TABLE IF NOT EXISTS ticks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset TEXT NOT NULL,
            ts REAL NOT NULL,
            price REAL NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_candles
        ON candles(asset, period, ts);

        CREATE INDEX IF NOT EXISTS idx_ticks
        ON ticks(asset, ts);
        """)

        columns = {
            row[1]
            for row in self.db.execute(
                "PRAGMA table_info(candles)"
            ).fetchall()
        }

        if "source" not in columns:
            self.db.execute(
                "ALTER TABLE candles "
                "ADD COLUMN source TEXT DEFAULT 'live'"
            )

        if "feed_id" not in columns:
            self.db.execute(
                "ALTER TABLE candles "
                "ADD COLUMN feed_id TEXT DEFAULT ''"
            )

        self.db.commit()

        print(
            "CANDLE DATABASE READY:",
            self.path,
            flush=True,
        )

    def save_candle(self, asset, period, candle):
        if not candle or len(candle) < 5:
            return False

        try:
            ts, open_, close, high, low = candle

            values = [
                float(open_),
                float(close),
                float(high),
                float(low),
            ]

            if not all(math.isfinite(v) for v in values):
                return False

            if min(values) <= 0:
                return False

            if high < max(open_, close):
                return False

            if low > min(open_, close):
                return False

            with self.lock:
                self.db.execute("""
                    INSERT OR REPLACE INTO candles (
                        asset, period, ts,
                        open, close, high, low,
                        source, feed_id
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    str(asset),
                    int(period),
                    int(ts),
                    values[0],
                    values[1],
                    values[2],
                    values[3],
                    str(classify_source(asset)),
                    str(FEED_ID),
                ))

                self.db.commit()

            return True

        except Exception as exc:
            print(
                "SAVE CANDLE ERROR:",
                repr(exc),
                flush=True,
            )
            return False

    def add_tick(self, asset, ts, price):
        with self.lock:
            self.db.execute("""
                INSERT INTO ticks(asset, ts, price)
                VALUES (?, ?, ?)
            """, (
                str(asset),
                float(ts),
                float(price),
            ))

            self.db.commit()

    def get_candles(self, asset, period=60, limit=200):
        with self.lock:
            rows = self.db.execute("""
                SELECT ts, open, close, high, low
                FROM candles
                WHERE asset=? AND period=?
                ORDER BY ts DESC
                LIMIT ?
            """, (
                str(asset),
                int(period),
                max(1, int(limit)),
            )).fetchall()

        return [
            list(row)
            for row in reversed(rows)
        ]

    def get(self, asset, period=60, limit=200):
        return self.get_candles(
            asset,
            period,
            limit,
        )

    def latest(self, asset, period=60):
        rows = self.get_candles(
            asset,
            period,
            1,
        )

        return rows[-1] if rows else None

    def series(self, min_candles=0, periods=None):
        try:
            with self.lock:
                if periods:
                    periods = [
                        int(p) for p in periods
                    ]

                    placeholders = ",".join(
                        "?" for _ in periods
                    )

                    query = f"""
                        SELECT asset, period
                        FROM candles
                        WHERE period IN ({placeholders})
                        GROUP BY asset, period
                        HAVING COUNT(*) >= ?
                        ORDER BY asset, period
                    """

                    params = periods + [
                        int(min_candles)
                    ]

                else:
                    query = """
                        SELECT asset, period
                        FROM candles
                        GROUP BY asset, period
                        HAVING COUNT(*) >= ?
                        ORDER BY asset, period
                    """

                    params = [int(min_candles)]

                rows = self.db.execute(
                    query,
                    params,
                ).fetchall()

            return [
                (row[0], int(row[1]))
                for row in rows
            ]

        except Exception as exc:
            print(
                "SERIES QUERY ERROR:",
                repr(exc),
                flush=True,
            )
            return []

    def load(self, asset, period=60, limit=5000):
        return self.get_candles(
            asset,
            period,
            limit,
        )

    def get_assets(self):
        with self.lock:
            rows = self.db.execute("""
                SELECT DISTINCT asset
                FROM candles
                ORDER BY asset
            """).fetchall()

        return [row[0] for row in rows]

    @property
    def assets(self):
        return self.get_assets()

    @property
    def total(self):
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM candles"
            ).fetchone()[0]

    @property
    def tick_total(self):
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM ticks"
            ).fetchone()[0]

    def count(self):
        return self.total

    def close(self):
        with self.lock:
            try:
                self.db.commit()
                self.db.close()
            except sqlite3.Error:
                pass


# --------------------------------------------------
# MARKETQX LIVE FEED
# --------------------------------------------------

class MultiFeed:

    def __init__(
        self,
        assets=None,
        periods=None,
        store=None,
        wait_instruments=75,
        verbose=False,
        **kwargs,
    ):

        self.store = store or CandleStore()

        self.periods = [
            int(p)
            for p in (periods or PERIODS)
        ]

        if not self.periods:
            raise ValueError(
                "At least one timeframe is required"
            )

        self.closed = False

        self.last_tick = {}
        self.tick_count = 0
        self.error_count = 0
        self.followed_count = 0

        self.lock = threading.RLock()

        # Current unfinished candles.
        # [timestamp, open, close, high, low]
        self.forming = {}

        self.qx = None
        self.instruments = {}
        self.assets = []

        try:
            print(
                "CONNECTING TO MARKETQX...",
                flush=True,
            )

            self.qx = MarketQX(
                verbose=verbose
            ).connect(
                wait_instruments=wait_instruments
            )

            self.instruments = (
                self.qx.instruments or {}
            )

            print(
                "MARKETQX CONNECTED:",
                bool(
                    getattr(
                        self.qx,
                        "connected",
                        False,
                    )
                ),
                flush=True,
            )

            print(
                "MARKETQX INSTRUMENT COUNT:",
                len(self.instruments),
                flush=True,
            )

            # Show a small sample for debugging.
            if self.instruments:
                print(
                    "MARKETQX INSTRUMENT SAMPLE:",
                    list(
                        self.instruments.items()
                    )[:10],
                    flush=True,
                )

            if not isinstance(self.instruments, dict):
                raise RuntimeError(
                    "Invalid MarketQX instrument list: "
                    f"{type(self.instruments).__name__}"
                )

            # User-provided assets take priority.
            if assets:
                self.assets = [
                    str(asset)
                    for asset in assets
                    if str(asset) in self.instruments
                ]
            else:
                self.assets = otc_assets(
                    self.instruments
                )

            print(
                "OTC PAIRS FOUND:",
                len(self.assets),
                flush=True,
            )

            print(
                "OTC PAIR SAMPLE:",
                self.assets[:15],
                flush=True,
            )

            if not self.assets:
                raise RuntimeError(
                    "No OTC pairs found. "
                    f"Instruments received: "
                    f"{len(self.instruments)}. "
                    "Check MARKETQX INSTRUMENT SAMPLE "
                    "in Render logs."
                )

            for asset in self.assets:
                for period in self.periods:
                    self.forming[
                        (asset, period)
                    ] = None

            # Register tick callback before following assets.
            self.qx.on_tick(
                self._on_tick
            )

            followed = 0

            for asset in self.assets:
                try:
                    self.qx.follow(
                        asset,
                        self.periods[0],
                    )

                    followed += 1

                except Exception as exc:
                    self.error_count += 1

                    print(
                        "FOLLOW ERROR:",
                        asset,
                        repr(exc),
                        flush=True,
                    )

            self.followed_count = followed

            if followed == 0:
                raise RuntimeError(
                    "Could not follow any OTC pair"
                )

            print(
                "MARKETQX FEED READY:",
                followed,
                "OTC pairs followed",
                flush=True,
            )

        except Exception:
            if self.qx is not None:
                try:
                    self.qx.close()
                except Exception:
                    pass

            raise

    # ----------------------------------------------
    # SAVE COMPLETED CANDLE
    # ----------------------------------------------

    def _save_closed(
        self,
        asset,
        period,
        candle,
    ):

        try:
            saved = self.store.save_candle(
                asset,
                period,
                candle,
            )

            if saved:
                print(
                    "CANDLE SAVED:",
                    asset,
                    period,
                    candle[0],
                    flush=True,
                )

        except Exception as exc:
            self.error_count += 1

            print(
                "CANDLE SAVE ERROR:",
                repr(exc),
                flush=True,
            )

    # ----------------------------------------------
    # LIVE TICK CALLBACK
    # ----------------------------------------------

    def _on_tick(
        self,
        asset,
        ts,
        price,
        direction=0,
    ):

        if self.closed:
            return

        asset = str(asset)

        if asset not in self.assets:
            return

        try:
            ts = float(ts)
            price = float(price)

            # Milliseconds -> seconds.
            if ts > 100000000000:
                ts /= 1000.0

            if (
                not math.isfinite(ts)
                or not math.isfinite(price)
                or ts <= 0
                or price <= 0
            ):
                return

            with self.lock:

                previous = self.last_tick.get(
                    asset
                )

                # Ignore older ticks.
                if previous and ts < previous[0]:
                    return

                self.last_tick[asset] = (
                    ts,
                    price,
                )

                self.tick_count += 1

                # Save raw tick.
                self.store.add_tick(
                    asset,
                    ts,
                    price,
                )

                for period in self.periods:

                    bucket = (
                        int(ts // period)
                        * period
                    )

                    key = (
                        asset,
                        period,
                    )

                    current = self.forming.get(
                        key
                    )

                    # First tick for this asset.
                    if current is None:
                        self.forming[key] = [
                            bucket,
                            price,
                            price,
                            price,
                            price,
                        ]
                        continue

                    old_bucket = int(
                        current[0]
                    )

                    if bucket == old_bucket:

                        # Update existing candle.
                        current[2] = price

                        current[3] = max(
                            current[3],
                            price,
                        )

                        current[4] = min(
                            current[4],
                            price,
                        )

                    elif bucket > old_bucket:

                        # Previous candle is now complete.
                        closed_candle = list(
                            current
                        )

                        self._save_closed(
                            asset,
                            period,
                            closed_candle,
                        )

                        # Start new candle.
                        self.forming[key] = [
                            bucket,
                            price,
                            price,
                            price,
                            price,
                        ]

                    # Older bucket is ignored.

        except Exception as exc:
            self.error_count += 1

            print(
                "TICK ERROR:",
                repr(exc),
                flush=True,
            )

    # ----------------------------------------------
    # GET CANDLES INCLUDING CURRENT FORMING CANDLE
    # ----------------------------------------------

    def get_candles(
        self,
        asset,
        period=60,
        limit=200,
    ):

        saved = self.store.get_candles(
            asset,
            period,
            limit,
        )

        with self.lock:
            current = self.forming.get(
                (asset, period)
            )

            if current:
                current = list(current)

        if current:

            if (
                not saved
                or saved[-1][0] != current[0]
            ):
                saved.append(current)

            else:
                saved[-1] = current

        return saved[-max(1, int(limit)):]

    # ----------------------------------------------
    # FEED STATUS
    # ----------------------------------------------

    def status(self):

        with self.lock:
            last_tick = max(
                (
                    value[0]
                    for value in self.last_tick.values()
                ),
                default=None,
            )

        qx_connected = bool(
            self.qx is not None
            and getattr(
                self.qx,
                "connected",
                False,
            )
        )

        return {
            "connected": (
                not self.closed
                and qx_connected
            ),
            "assets": len(self.assets),
            "followed": self.followed_count,
            "ticks": self.tick_count,
            "errors": self.error_count,
            "last_tick": last_tick,
            "database_candles": self.store.total,
            "database_ticks": self.store.tick_total,
        }

    # ----------------------------------------------
    # CLOSE FEED
    # ----------------------------------------------

    def close(self):

        if self.closed:
            return

        self.closed = True

        if self.qx is not None:
            try:
                self.qx.close()

            except Exception as exc:
                print(
                    "FEED CLOSE ERROR:",
                    repr(exc),
                    flush=True,
                )