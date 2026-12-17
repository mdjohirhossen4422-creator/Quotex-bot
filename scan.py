#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations
import math, time

SCANNER_COUNT = 30
CONFIRMATION_COUNT = 70
TOTAL_SENSORS = 100
PREVIEW_MIN_CANDLES = 5
CONFIRMED_MIN_CANDLES = 8

def _row(item):
    try:
        if isinstance(item, dict):
            ts=item.get("timestamp",item.get("time",item.get("from",item.get("at"))))
            op=item.get("open",item.get("o")); cl=item.get("close",item.get("c"))
            hi=item.get("high",item.get("max",item.get("h"))); lo=item.get("low",item.get("min",item.get("l")))
        else:
            ts,op,cl,hi,lo=item[:5]
        ts=float(ts)
        if ts>10_000_000_000: ts/=1000
        op,cl,hi,lo=map(float,(op,cl,hi,lo))
        if not all(math.isfinite(x) for x in (ts,op,cl,hi,lo)): return None
        hi=max(hi,op,cl); lo=min(lo,op,cl)
        return int(ts),op,cl,hi,lo
    except Exception: return None

def _get_candles(feed,asset,period=60,limit=160):
    rows=None
    for obj in (feed,getattr(feed,"store",None)):
        getter=getattr(obj,"get_candles",None) if obj is not None else None
        if callable(getter):
            try: rows=getter(asset,period,limit)
            except TypeError:
                try: rows=getter(asset=asset,period=period,limit=limit)
                except Exception: rows=None
            except Exception: rows=None
            if rows is not None: break
    cleaned=[_row(x) for x in (rows or [])]
    by_ts={x[0]:x for x in cleaned if x}
    return [by_ts[k] for k in sorted(by_ts)][-limit:]

def _ema(v,n):
    if not v:return []
    a=2/(n+1); out=[v[0]]
    for x in v[1:]:out.append(a*x+(1-a)*out[-1])
    return out

def _rsi(v,n=14):
    d=[v[i]-v[i-1] for i in range(1,len(v))][-n:]
    if not d:return 50.0
    g=sum(max(x,0) for x in d)/len(d); l=sum(max(-x,0) for x in d)/len(d)
    return 100.0 if l==0 and g else (50.0 if l==0 else 100-100/(1+g/l))

def _analyse(asset,c,period=60):
    n=len(c); ts=c[-1][0] if c else None
    out={"asset":asset,"pair":asset,"timeframe":"M1" if period==60 else str(period),
         "candles":n,"required_candles":8,"latest_candle_ts":ts,
         "scanner_up":0,"scanner_down":0,"confirmation_up":0,"confirmation_down":0,
         "confidence":0,"status":"WAIT","direction":"WAIT","signal":"WAIT",
         "reason":"Not enough completed candle data"}
    if n<5:return out
    o=[x[1] for x in c]; cl=[x[2] for x in c]; hi=[x[3] for x in c]; lo=[x[4] for x in c]
    ch=[(cl[i]-cl[i-1])/max(abs(cl[i-1]),1e-10) for i in range(1,n)]
    e5,e9,e20=_ema(cl,5),_ema(cl,9),_ema(cl,20)
    rsi=_rsi(cl); rng=[max(1e-10,hi[i]-lo[i]) for i in range(n)]
    body=(cl[-1]-o[-1])/rng[-1]; pos=(cl[-1]-lo[-1])/rng[-1]
    vol=sum(rng[-min(14,n):])/min(14,n); volratio=rng[-1]/max(vol,1e-10)
    tf=e5[-1]-e9[-1]; tslo=e9[-1]-e20[-1]
    mom3=cl[-1]-cl[-4]; mom5=cl[-1]-cl[-min(6,n)]
    drift=sum(ch[-min(8,len(ch)):])/max(1,min(8,len(ch)))

    # 30 scanner votes: momentum, trend, and close-location checks.
    su=sd=0
    for i in range(30):
        lb=2+i%6; d=sum(ch[-lb:]); threshold=.000015+(i//6)*.000008
        score=(1 if d>threshold else -1 if d < -threshold else 0)
        if i%3==0: score += (1 if tf>0 else -1 if tf<0 else 0)
        elif i%3==1: score += (1 if mom3>0 else -1 if mom3<0 else 0)
        else: score += (1 if pos>.58 else -1 if pos<.42 else 0)
        if score>0:su+=1
        elif score<0:sd+=1

    # 70 confirmation votes across seven distinct rule families.
    cu=cd=0
    for i in range(70):
        fam=i%7; v=i//7; up=dn=False
        if fam==0: up=e5[-1]>e9[-1]>e20[-1]; dn=e5[-1]<e9[-1]<e20[-1]
        elif fam==1: up=52+v*.5<rsi<76; dn=24<rsi<48-v*.5
        elif fam==2: up=tf>0 and tslo>0; dn=tf<0 and tslo<0
        elif fam==3: up=pos>.55+v*.008; dn=pos<.45-v*.008
        elif fam==4: up=cl[-1]>cl[-2] and hi[-1]>=hi[-2]; dn=cl[-1]<cl[-2] and lo[-1]<=lo[-2]
        elif fam==5: up=body>.12+v*.008; dn=body<-(.12+v*.008)
        else: up=volratio<2.8 and mom5>0 and drift>0; dn=volratio<2.8 and mom5<0 and drift<0
        if up:cu+=1
        elif dn:cd+=1

    sr=max(su,sd)/max(1,su+sd); cr=max(cu,cd)/max(1,cu+cd)
    same=(su>sd and cu>cd) or (sd>su and cd>cu)
    direction="UP" if su>sd and cu>cd else "DOWN" if sd>su and cd>cu else "WAIT"
    confidence=round(100*(.35*sr+.65*cr)) if same else 0
    enough=sr>=(.60 if n<8 else .63) and cr>=(.60 if n<8 else .64)
    if not same or not enough or confidence<60:
        status="WAIT"; direction="WAIT"; reason="Scanner and confirmation do not agree strongly"
    elif n<8:
        status="PREVIEW"; confidence=min(confidence,69); reason=f"Preliminary bias; {n}/8 candles"
    else:
        status="CONFIRMED"; reason="Scanner and confirmation agree on latest candle"
    out.update({"scanner_up":su,"scanner_down":sd,"confirmation_up":cu,"confirmation_down":cd,
        "scanner_agreement":round(sr*100),"confirmation_agreement":round(cr*100),
        "confidence":confidence,"status":status,"direction":direction,"signal":direction,
        "reason":reason,"rsi":round(rsi,1),"volatility_ratio":round(volratio,2),
        "latest_close":cl[-1]})
    return out

def analyze_pair(asset,feed,period=60):
    return _analyse(asset,_get_candles(feed,asset,period),period)

def scan_all(assets=None,feed=None,engine="hybrid",top=300,include_neutral=True,period=60,**kwargs):
    results=[]
    for asset in list(assets or []):
        try:r=analyze_pair(asset,feed,period)
        except Exception as e:
            r={"asset":asset,"pair":asset,"status":"WAIT","direction":"WAIT","signal":"WAIT",
               "confidence":0,"candles":0,"required_candles":8,"latest_candle_ts":None,
               "reason":str(e),"scanner_up":0,"scanner_down":0,"confirmation_up":0,"confirmation_down":0}
        results.append(r)
    results.sort(key=lambda x:(x.get("status")=="CONFIRMED",x.get("confidence",0)),reverse=True)
    return {"engine":"30 SCANNER + 70 CONFIRMATION","sensor_count":100,"scanner_count":30,
            "confirmation_count":70,"results":results[:top],
            "signals":[x for x in results if x.get("status")=="CONFIRMED"],
            "previews":[x for x in results if x.get("status")=="PREVIEW"],
            "scan_meta":{"assets":len(assets or []),"period":period,"scanned_at":int(time.time())}}

analyze=analyze_pair