#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT candle storage and MarketQX adapter.
Requires the user's existing market_qx_candles.py feed module.
"""
from __future__ import annotations
import os, time, sqlite3, threading, traceback
from pathlib import Path
from typing import Any

TARGET_PAIRS = ("USDBDT_otc", "AUDCHF_otc")

class CandleStore:
    def __init__(self, path=None):
        self.path = path or os.getenv("CANDLE_DB", "data/candles.db")
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        with self._connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS candles(
                asset TEXT NOT NULL, period INTEGER NOT NULL, timestamp INTEGER NOT NULL,
                open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                close REAL NOT NULL, volume REAL DEFAULT 0,
                PRIMARY KEY(asset,period,timestamp))""")
            db.execute("""CREATE TABLE IF NOT EXISTS ticks(
                id INTEGER PRIMARY KEY AUTOINCREMENT, asset TEXT NOT NULL,
                timestamp REAL NOT NULL, price REAL NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS idx_candles_asset_period ON candles(asset,period,timestamp)")
            db.execute("CREATE INDEX IF NOT EXISTS idx_ticks_asset_time ON ticks(asset,timestamp)")
    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        db.row_factory = sqlite3.Row
        return db
    def add_tick(self, asset, timestamp, price):
        ts, price = float(timestamp), float(price)
        with self.lock, self._connect() as db:
            db.execute("INSERT INTO ticks(asset,timestamp,price) VALUES(?,?,?)",(asset,ts,price))
            period = 60
            bucket = int(ts // period) * period
            row = db.execute("SELECT open,high,low,close,volume FROM candles WHERE asset=? AND period=? AND timestamp=?",(asset,period,bucket)).fetchone()
            if row:
                o, h, l, _, v = row
                db.execute("UPDATE candles SET high=?,low=?,close=?,volume=? WHERE asset=? AND period=? AND timestamp=?",
                           (max(h,price),min(l,price),price,v+1,asset,period,bucket))
            else:
                db.execute("INSERT OR REPLACE INTO candles(asset,period,timestamp,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?,?)",
                           (asset,period,bucket,price,price,price,price,1))
    def add_candle(self, asset, period, timestamp, open_, high, low, close, volume=0):
        with self.lock, self._connect() as db:
            db.execute("""INSERT OR REPLACE INTO candles
                (asset,period,timestamp,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?,?)""",
                (asset,int(period),int(timestamp),float(open_),float(high),float(low),float(close),float(volume)))
    def get_candles(self, asset, period=60, limit=200):
        with self._connect() as db:
            rows = db.execute("""SELECT timestamp,open,high,low,close,volume FROM candles
                WHERE asset=? AND period=? ORDER BY timestamp DESC LIMIT ?""",(asset,int(period),int(limit))).fetchall()
        return [tuple(r) for r in reversed(rows)]
    def assets(self):
        with self._connect() as db:
            return [r[0] for r in db.execute("SELECT DISTINCT asset FROM candles ORDER BY asset")]
    def candles(self, asset=None, period=60):
        with self._connect() as db:
            if asset:
                return db.execute("SELECT COUNT(*) FROM candles WHERE asset=? AND period=?",(asset,int(period))).fetchone()[0]
            return db.execute("SELECT COUNT(*) FROM candles").fetchone()[0]
    def ticks(self, asset=None):
        with self._connect() as db:
            if asset:
                return db.execute("SELECT COUNT(*) FROM ticks WHERE asset=?",(asset,)).fetchone()[0]
            return db.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
    def count(self, asset=None, period=60):
        return self.candles(asset, period)
    def series(self, asset, period=60, limit=200):
        return self.get_candles(asset, period, limit)
    def status(self):
        return {"db": self.path, "assets": self.assets(), "candles": self.candles(), "ticks": self.ticks()}

class MultiFeed:
    def __init__(self, assets=None, periods=None, store=None, wait_instruments=75,
                 verbose=False, retry_seconds=12, ssid="", host="ws2.market-qx.info",
                 origin="https://market-qx.info", proxy=None, **kwargs):
        self.assets = list(assets or TARGET_PAIRS)
        self.periods = list(periods or [60])
        self.store = store or CandleStore()
        self.wait_instruments = wait_instruments
        self.verbose = verbose
        self.retry_seconds = retry_seconds
        self.ssid = ssid
        self.host, self.origin, self.proxy = host, origin, proxy
        self.qx = None
        self.connected = False
        self.error = None
        self.started = False
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._worker, daemon=True, name="MarketQXFeed")
        self.thread.start()
    def _log(self, *args):
        if self.verbose: print("[MultiFeed]", *args, flush=True)
    def _on_tick(self, *args, **kwargs):
        try:
            # Common callback forms: (asset, price, timestamp) or dict payload.
            if args and isinstance(args[0], dict):
                d=args[0]; asset=d.get("asset",d.get("symbol",d.get("pair")))
                price=d.get("price",d.get("quote",d.get("close")))
                ts=d.get("timestamp",d.get("time",time.time()))
            else:
                asset=args[0] if len(args)>0 else kwargs.get("asset")
                price=args[1] if len(args)>1 else kwargs.get("price")
                ts=args[2] if len(args)>2 else kwargs.get("timestamp",time.time())
            if asset and price is not None and str(asset) in self.assets:
                self.store.add_tick(str(asset), ts, price)
        except Exception as exc:
            self.error = f"tick callback: {exc}"
    def _worker(self):
        while not self.stop_event.is_set():
            try:
                from market_qx_candles import MarketQX
                self._log("Connecting MarketQX...")
                self.qx = MarketQX(host=self.host, origin=self.origin)
                connected = self.qx.connect(wait_instruments=self.wait_instruments)
                if connected is False:
                    raise RuntimeError("MarketQX connect returned False")
                # Register callback using the API from the existing feed module.
                if hasattr(self.qx, "on_tick"):
                    self.qx.on_tick(self._on_tick)
                self.connected = bool(getattr(self.qx, "connected", True))
                self.error = None
                self.started = True
                for asset in self.assets:
                    try:
                        self.qx.follow(asset, period=self.periods[0])
                    except TypeError:
                        self.qx.follow(asset)
                    except Exception as exc:
                        self._log("follow failed", asset, exc)
                self._log("Connected; following", self.assets)
                while not self.stop_event.wait(2):
                    self.connected = bool(getattr(self.qx, "connected", self.connected))
                    if not self.connected: break
                if self.qx and hasattr(self.qx, "close"): self.qx.close()
            except Exception as exc:
                self.error = f"{type(exc).__name__}: {exc}"
                self.connected = False
                self._log(self.error)
                if self.verbose: traceback.print_exc()
            self.connected = False
            self.stop_event.wait(self.retry_seconds)
    def get_candles(self, asset, period=60, limit=200):
        return self.store.get_candles(asset, period, limit)
    def status(self):
        return {"connected": self.connected, "connection": "CONNECTED" if self.connected else "DISCONNECTED",
                "assets": self.assets, "target_pairs": self.assets,
                "candles": self.store.candles(), "ticks": self.store.ticks(),
                "error": self.error, "started": self.started}
    def close(self):
        self.stop_event.set()
        try:
            if self.qx and hasattr(self.qx, "close"): self.qx.close()
        except Exception: pass