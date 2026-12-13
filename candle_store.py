#!/usr/bin/env python3
# Candle format everywhere: [timestamp, open, close, high, low]
import os, sqlite3, threading, time
from pathlib import Path

try:
    from market_qx_candles import MarketQX, CandleBuilder
    IMPORT_ERROR = None
except Exception as e:
    MarketQX = CandleBuilder = None
    IMPORT_ERROR = str(e)

DB_PATH = os.environ.get("CANDLE_DB", "data/candles.db")
PERIODS = [60]

def norm_ts(v):
    v = float(v)
    return int(v / 1000 if v > 10_000_000_000 else v)

class CandleStore:
    def __init__(self, path=DB_PATH):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.closed = False
        self.db = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS candles(asset TEXT,period INTEGER,ts INTEGER,
          open REAL,close REAL,high REAL,low REAL,PRIMARY KEY(asset,period,ts));
        CREATE INDEX IF NOT EXISTS idx_candles ON candles(asset,period,ts DESC);
        CREATE TABLE IF NOT EXISTS ticks(id INTEGER PRIMARY KEY,asset TEXT,ts INTEGER,price REAL,direction INTEGER);
        """)
        self.db.commit()

    def save_candle(self, asset, period, candle):
        try:
            ts, op, cl, hi, lo = list(candle)[:5]
            ts, op, cl, hi, lo = norm_ts(ts), float(op), float(cl), float(hi), float(lo)
            if not asset or min(op, cl, hi, lo) <= 0 or hi < max(op, cl) or lo > min(op, cl):
                return
            with self.lock:
                if self.closed: return
                self.db.execute("""INSERT INTO candles VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(asset,period,ts) DO UPDATE SET close=excluded.close,
                high=MAX(high,excluded.high),low=MIN(low,excluded.low)""",
                (str(asset), int(period), ts, op, cl, hi, lo))
                self.db.commit()
        except (ValueError, TypeError, IndexError, OverflowError):
            return

    def add_tick(self, asset, ts, price, direction=0):
        try:
            ts, price = norm_ts(ts), float(price)
            if not asset or price <= 0: return
            with self.lock:
                if self.closed: return
                self.db.execute("INSERT INTO ticks(asset,ts,price,direction) VALUES(?,?,?,?)",
                                (str(asset), ts, price, int(direction or 0)))
                self.db.commit()
        except Exception: return

    def get_candles(self, asset, period=60, limit=500):
        with self.lock:
            if self.closed: return []
            rows = self.db.execute("""SELECT ts,open,close,high,low FROM candles
              WHERE asset=? AND period=? ORDER BY ts DESC LIMIT ?""",
              (str(asset), int(period), max(1,int(limit)))).fetchall()
        rows.reverse()
        return [[int(t),float(o),float(c),float(h),float(l)] for t,o,c,h,l in rows]

    def get(self,a,period=60,limit=500): return self.get_candles(a,period,limit)
    def load(self,a,period=60,limit=500): return self.get_candles(a,period,limit)
    def latest(self,a,period=60):
        x=self.get_candles(a,period,1)
        return x[-1] if x else None
    def get_assets(self):
        with self.lock:
            if self.closed:return []
            return [x[0] for x in self.db.execute("SELECT DISTINCT asset FROM candles ORDER BY asset")]
    @property
    def assets(self): return self.get_assets()
    def count(self,asset=None,period=60):
        with self.lock:
            if self.closed:return 0
            if asset:r=self.db.execute("SELECT COUNT(*) FROM candles WHERE asset=? AND period=?",(asset,period)).fetchone()
            else:r=self.db.execute("SELECT COUNT(*) FROM candles WHERE period=?",(period,)).fetchone()
            return int(r[0])
    def close(self):
        with self.lock:
            if not self.closed:self.db.commit();self.db.close();self.closed=True

class MultiFeed:
    def __init__(self,assets=None,periods=None,store=None,wait_instruments=75,verbose=False,**kwargs):
        if MarketQX is None: raise RuntimeError("market_qx_candles import failed: "+str(IMPORT_ERROR))
        self.periods=[60]
        self.store=store or CandleStore()
        self.owns_store=store is None
        self.lock=threading.RLock()
        self.closed=False; self.connected=False; self.error=None
        self.tick_count=0; self.saved_count=0; self.last_tick=0
        self.builders={}; self.assets=[]
        self.qx=MarketQX(verbose=verbose)
        try:
            self.qx.connect(wait_instruments=float(wait_instruments))
            instruments=getattr(self.qx,"instruments",{}) or {}
            found=list(instruments.keys()) if isinstance(instruments,dict) else []
            if not found:
                for x in instruments:
                    if isinstance(x,str):found.append(x)
                    elif isinstance(x,(tuple,list)) and len(x)>1:found.append(str(x[1]))
                    elif isinstance(x,dict):
                        s=x.get("symbol") or x.get("name") or x.get("asset")
                        if s:found.append(str(s))
            found=list(dict.fromkeys(x for x in found if "otc" in str(x).lower()))
            if assets:
                lookup={x.lower():x for x in found}
                self.assets=[lookup[x.lower()] for x in assets if str(x).lower() in lookup] or found
            else:self.assets=found
            if not self.assets:raise RuntimeError("No OTC pairs found in MarketQX instrument list")
            self.qx.on_tick(self._on_tick)
            for a in self.assets:
                self._builder(a)
                self.qx.follow(a,60)
            self.connected=True
            print("MARKETQX CONNECTED:",len(self.assets),"OTC pairs",flush=True)
        except Exception:
            try:self.qx.close()
            except Exception:pass
            if self.owns_store:self.store.close()
            raise

    def _builder(self,a):
        b=CandleBuilder(period=60,on_closed=lambda c,asset=a:self._closed_candle(asset,c))
        self.builders[a]=b
        return b

    def _closed_candle(self,a,c):
        self.store.save_candle(a,60,c)
        with self.lock:self.saved_count+=1

    def _on_tick(self,a,ts,price,direction=0,*extra):
        try:
            a=str(a).strip()
            if "otc" not in a.lower():return
            ts=norm_ts(ts);price=float(price)
            if price<=0:return
            self.store.add_tick(a,ts,price,direction)
            with self.lock:
                if a not in self.assets:self.assets.append(a)
                self.tick_count+=1;self.last_tick=ts
                b=self.builders.get(a)
                if b is None:b=self._builder(a)
            b.add(ts,price)
        except Exception as e:self.error=str(e)

    def status(self):
        alive=bool(self.connected and not self.closed and getattr(self.qx,"connected",False))
        return {"connected":alive,"connection":"CONNECTED" if alive else "DISCONNECTED",
                "pairs":len(self.assets),"assets":list(self.assets),"ticks":self.tick_count,
                "candles":self.saved_count,"last_tick":self.last_tick,
                "tick_age":max(0,int(time.time())-self.last_tick) if self.last_tick else None,
                "error":self.error,"timeframe":"M1","timeframes":["M1"]}

    def close(self):
        if self.closed:return
        self.closed=True;self.connected=False
        try:self.qx.close()
        except Exception:pass
        if self.owns_store:self.store.close()
