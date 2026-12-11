from __future__ import annotations

import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Iterable

# MarketQX websocket decoder/collector is kept in its own module.
# This module stores decoded ticks and completed M1 candles.
try:
    from market_qx_candles import MarketQX, CandleBuilder
except Exception as exc:
    MarketQX = None
    CandleBuilder = None
    _MARKET_IMPORT_ERROR = exc
else:
    _MARKET_IMPORT_ERROR = None


DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")
PERIODS = [60]
TIMEFRAMES = [(60, "1m")]
DEFAULT_LIMIT = 500


def _normalise_ts(value: Any) -> int:
    ts = float(value)
    if ts > 10_000_000_000:  # milliseconds -> seconds
        ts /= 1000.0
    return int(ts)


class CandleStore:
    """Thread-safe SQLite store. Candle rows are [timestamp, open, close, high, low]."""

    def __init__(self, path: str | os.PathLike = DB_PATH):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.executescript("""
            CREATE TABLE IF NOT EXISTS candles (
                asset TEXT NOT NULL,
                period INTEGER NOT NULL,
                ts INTEGER NOT NULL,
                open REAL NOT NULL,
                close REAL NOT NULL,
                high REAL NOT NULL,
                low REAL NOT NULL,
                PRIMARY KEY(asset, period, ts)
            );
            CREATE INDEX IF NOT EXISTS idx_candles_asset_period_ts
                ON candles(asset, period, ts DESC);
            CREATE TABLE IF NOT EXISTS ticks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                asset TEXT NOT NULL,
                ts INTEGER NOT NULL,
                price REAL NOT NULL,
                direction INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_ticks_asset_ts
                ON ticks(asset, ts DESC);
        """)
        self._conn.commit()
        self._closed = False

    def save_candle(self, asset: str, period: int, candle: Iterable[Any]) -> None:
        row = list(candle)
        if len(row) < 5:
            return
        ts, op, cl, hi, lo = row[:5]
        asset = str(asset).strip()
        if not asset:
            return
        values = (asset, int(period), _normalise_ts(ts),
                  float(op), float(cl), float(hi), float(lo))
        with self._lock:
            if self._closed:
                return
            self._conn.execute("""
                INSERT INTO candles(asset,period,ts,open,close,high,low)
                VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(asset,period,ts) DO UPDATE SET
                    open=excluded.open, close=excluded.close,
                    high=excluded.high, low=excluded.low
            """, values)
            self._conn.commit()

    def add_tick(self, asset: str, ts: Any, price: Any, direction: int = 0) -> None:
        asset = str(asset).strip()
        try:
            timestamp, value = _normalise_ts(ts), float(price)
        except (TypeError, ValueError, OverflowError):
            return
        if not asset or value <= 0:
            return
        with self._lock:
            if self._closed:
                return
            self._conn.execute(
                "INSERT INTO ticks(asset,ts,price,direction) VALUES(?,?,?,?)",
                (asset, timestamp, value, int(direction or 0))
            )
            self._conn.commit()

    def get_candles(self, asset: str, period: int = 60,
                    limit: int = DEFAULT_LIMIT) -> list[list[float]]:
        with self._lock:
            if self._closed:
                return []
            rows = self._conn.execute("""
                SELECT ts,open,close,high,low FROM candles
                WHERE asset=? AND period=? ORDER BY ts DESC LIMIT ?
            """, (str(asset), int(period), max(1, int(limit)))).fetchall()
        rows.reverse()
        return [[int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])]
                for r in rows]

    # Compatibility helpers used by earlier dashboard/scanner versions.
    def get(self, asset: str, period: int = 60, limit: int = DEFAULT_LIMIT):
        return self.get_candles(asset, period, limit)

    def load(self, asset: str, period: int = 60, limit: int = DEFAULT_LIMIT):
        return self.get_candles(asset, period, limit)

    def latest(self, asset: str, period: int = 60):
        rows = self.get_candles(asset, period, 1)
        return rows[-1] if rows else None

    def get_assets(self) -> list[str]:
        with self._lock:
            if self._closed:
                return []
            rows = self._conn.execute(
                "SELECT DISTINCT asset FROM candles ORDER BY asset"
            ).fetchall()
        return [r[0] for r in rows]

    @property
    def assets(self) -> list[str]:
        return self.get_assets()

    def count(self, asset: str | None = None, period: int = 60) -> int:
        with self._lock:
            if self._closed:
                return 0
            if asset:
                row = self._conn.execute(
                    "SELECT COUNT(*) FROM candles WHERE asset=? AND period=?",
                    (str(asset), int(period))
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COUNT(*) FROM candles WHERE period=?", (int(period),)
                ).fetchone()
        return int(row[0] or 0)

    @property
    def total(self) -> int:
        return self.count()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._conn.commit()
                self._conn.close()
                self._closed = True


class MultiFeed:
    """
    Live MarketQX OTC feed + M1 candle builder.
    Requires market_qx_candles.py in the same GitHub repository.
    The MarketQX module must expose MarketQX and CandleBuilder.
    """

    def __init__(self, assets=None, periods=None, store: CandleStore | None = None,
                 wait_instruments: int = 75, verbose: bool = False, **kwargs):
        if MarketQX is None or CandleBuilder is None:
            raise RuntimeError(
                "market_qx_candles.py could not be imported. "
                "Keep that file in the repository root. "
                f"Import detail: {_MARKET_IMPORT_ERROR}"
            )
        self.periods = [int(p) for p in (periods or PERIODS)]
        self.periods = self.periods or [60]
        self.period = self.periods[0]
        self.store = store or CandleStore()
        self._owns_store = store is None
        self.verbose = bool(verbose)
        self._lock = threading.RLock()
        self._closed = False
        self._connected = False
        self._error = None
        self._last_tick = 0
        self._tick_count = 0
        self._saved_count = 0
        self._builders: dict[str, Any] = {}
        self._forming: dict[str, list[float]] = {}
        self._requested_assets = list(assets) if assets else None
        self.assets: list[str] = []

        try:
            self.qx = MarketQX(verbose=self.verbose)
            result = self.qx.connect(wait_instruments=float(wait_instruments))
            instruments = getattr(self.qx, "instruments", None) or []
            discovered = []
            for item in instruments:
                if isinstance(item, str):
                    symbol = item
                elif isinstance(item, (list, tuple)) and len(item) > 1:
                    symbol = str(item[1])
                elif isinstance(item, dict):
                    symbol = str(item.get("symbol") or item.get("name") or item.get("asset") or "")
                else:
                    symbol = ""
                if symbol and ("_otc" in symbol.lower() or "otc" in symbol.lower()):
                    discovered.append(symbol)

            if self._requested_assets:
                available = set(discovered)
                selected = [a for a in self._requested_assets if a in available]
                self.assets = selected or discovered
            else:
                self.assets = discovered

            if not self.assets:
                raise RuntimeError("No OTC pairs found in MarketQX instrument list")

            self.qx.on_tick(self._on_tick)
            for asset in self.assets:
                self._builders[asset] = CandleBuilder(
                    period=self.period,
                    on_closed=lambda candle, a=asset: self._save_closed(a, candle)
                )
                self.qx.follow(asset, self.period)

            self._connected = True
            if self.verbose:
                print(f"MARKETQX INSTRUMENTS: {len(self.assets)} OTC pairs")
        except Exception as exc:
            self._error = str(exc)
            try:
                if getattr(self, "qx", None):
                    self.qx.close()
            except Exception:
                pass
            raise

    def _save_closed(self, asset: str, candle) -> None:
        try:
            row = list(candle)
            if len(row) >= 5:
                self.store.save_candle(asset, self.period, row[:5])
                with self._lock:
                    self._saved_count += 1
                if self.verbose:
                    print(f"CANDLE SAVED: {asset} {self.period} {row[0]}")
        except Exception as exc:
            self._error = f"candle save: {exc}"
            if self.verbose:
                print("CANDLE SAVE ERROR:", exc)

    def _on_tick(self, asset, ts, price, direction=0, *extra) -> None:
        try:
            asset = str(asset)
            timestamp = _normalise_ts(ts)
            value = float(price)
            if value <= 0:
                return
            self.store.add_tick(asset, timestamp, value, direction)
            builder = self._builders.get(asset)
            if builder is None:
                # Accept newly observed OTC instruments without restarting.
                if "_otc" not in asset.lower() and "otc" not in asset.lower():
                    return
                with self._lock:
                    if asset not in self.assets:
                        self.assets.append(asset)
                    builder = self._builders.setdefault(
                        asset,
                        CandleBuilder(period=self.period,
                                      on_closed=lambda candle, a=asset: self._save_closed(a, candle))
                    )
            builder.add(timestamp, value)
            with self._lock:
                self._last_tick = timestamp
                self._tick_count += 1
                forming = getattr(builder, "forming", None)
                if forming:
                    self._forming[asset] = list(forming)
            if self.verbose and self._tick_count % 100 == 0:
                print(f"DECODED TICKS: {self._tick_count}")
        except Exception as exc:
            self._error = f"tick handler: {exc}"
            if self.verbose:
                print("TICK HANDLER ERROR:", exc)

    def get_candles(self, asset: str, period: int = 60,
                    limit: int = DEFAULT_LIMIT) -> list[list[float]]:
        period = int(period or self.period)
        rows = self.store.get_candles(asset, period, limit)
        if period == self.period:
            builder = self._builders.get(str(asset))
            forming = getattr(builder, "forming", None) if builder else None
            if forming:
                forming_row = list(forming)
                if len(forming_row) >= 5:
                    ts = _normalise_ts(forming_row[0])
                    if not rows or ts > rows[-1][0]:
                        rows.append([ts] + [float(x) for x in forming_row[1:5]])
                    elif ts == rows[-1][0]:
                        rows[-1] = [ts] + [float(x) for x in forming_row[1:5]]
        return rows[-max(1, int(limit)):]

    def status(self) -> dict:
        with self._lock:
            return {
                "connected": bool(self._connected and not self._closed),
                "connection": "CONNECTED" if self._connected and not self._closed else "DISCONNECTED",
                "pairs": len(self.assets),
                "assets": list(self.assets),
                "ticks": self._tick_count,
                "candles": self._saved_count,
                "last_tick": self._last_tick,
                "error": self._error,
                "timeframe": "M1" if self.period == 60 else str(self.period),
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._connected = False
        try:
            self.qx.close()
        except Exception:
            pass
        if self._owns_store:
            self.store.close()


__all__ = [
    "CandleStore", "MultiFeed", "PERIODS", "TIMEFRAMES", "DB_PATH"
]