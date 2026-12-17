from __future__ import annotations
import math, time

SCANNER_COUNT=30
CONFIRMATION_COUNT=70
TOTAL_SENSORS=100
PREVIEW_MIN_CANDLES=5
CONFIRMED_MIN_CANDLES=8

def _row(item):
    try:
        if isinstance(item,dict):
            ts=item.get("timestamp",item.get("time",item.get("from",item.get("at"))))
            op=item.get("open",item.get("o")); cl=item.get("close",item.get("c"))
            hi=item.get("high",item.get("max",item.get("h"))); lo=item.get("low",item.get("min",item.get("l")))
        else: ts,op,cl,hi,lo=item[:5]
        ts=float(ts); ts=ts/1000 if ts>10_000_000_000 else ts
        op,cl,hi,lo=map(float,(op,cl,hi,lo))
        if ts<=0 or min(op,cl,hi,lo)<=0 or not all(math.isfinite(x) for x in (ts,op,cl,hi,lo)): return None
        return int(ts),op,cl,max(hi,op,cl),min(lo,op,cl)
    except Exception: return None

def _get_candles(feed,asset,period=60,limit=160):
    rows=None
    for obj in (feed,getattr(feed,"store",None)):
        fn=getattr(obj,"get_candles",None) if obj is not None else None
        if callable(fn):
            try: rows=fn(asset,period,limit)
            except TypeError:
                try: rows=fn(asset=asset,period=period,limit=limit)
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
    if l<=1e-15:return 100.0 if g>1e-15 else 50.0
    return 100-100/(1+g/l)

def _vote(x,t):
    return 1 if x>t else -1 if x < -t else 0

def _analyse(asset,c,period=60):
    n=len(c); ts=c[-1][0] if c else None
    out={"asset":asset,"pair":asset,"timeframe":"M1" if period==60 else str(period),
         "candles":n,"required_candles":8,"latest_candle_ts":ts,
         "scanner_up":0,"scanner_down":0,"confirmation_up":0,"confirmation_down":0,
         "scanner_agreement":0,"confirmation_agreement":0,"confidence":0,
         "status":"WAIT","direction":"WAIT","signal":"WAIT","reason":"Not enough completed candle data"}
    if n<5:return out
    o=[x[1] for x in c]; cl=[x[2] for x in c]; hi=[x[3] for x in c]; lo=[x[4] for x in c]
    ch=[(cl[i]-cl[i-1])/max(abs(cl[i-1]),1e-12) for i in range(1,n)]
    e5,e9,e20=_ema(cl,5),_ema(cl,9),_ema(cl,20)
    rsi=_rsi(cl); scale=max(abs(cl[-1]),1e-12)
    ran=max(hi[-1]-lo[-1],scale*1e-8,1e-12)
    body=(cl[-1]-o[-1])/ran; pos=(cl[-1]-lo[-1])/ran
    avg=sum(max(hi[i]-lo[i],1e-12) for i in range(max(0,n-14),n))/min(14,n)
    vr=(hi[-1]-lo[-1])/max(avg,1e-12)
    gap=e5[-1]-e9[-1]; longgap=e9[-1]-e20[-1]
    mom3=cl[-1]-cl[-min(4,n)]; mom5=cl[-1]-cl[-min(6,n)]
    drift=sum(ch[-min(8,len(ch)):]) if ch else 0.0
    su=sd=0
    # 30 scanners in six symmetric families, five thresholds each.
    for i in range(30):
        f,v=i%6,i//6; t=scale*(.000008+v*.000008)
        if f==0: vote=_vote(sum(ch[-(2+v):]),.000012+v*.000012)
        elif f==1: vote=_vote(gap,t*.12)
        elif f==2: vote=_vote(mom3,t)
        elif f==3: vote=_vote(pos-.5,.025+v*.015)
        elif f==4: vote=_vote(body,.06+v*.07)
        else: vote=_vote(gap+longgap*.25,t*.1)
        if vote>0:su+=1
        elif vote<0:sd+=1
    cu=cd=0
    # 70 confirmation sensors, ten variants in seven balanced rule families.
    for i in range(70):
        f,v=i%7,i//7; vote=0
        if f==0:
            margin=scale*(.000004*(v+1))
            if e5[-1]>e9[-1]+margin and e9[-1]>e20[-1]:vote=1
            elif e5[-1]<e9[-1]-margin and e9[-1]<e20[-1]:vote=-1
        elif f==1:
            if 54+v*1.5<rsi<78:vote=1
            elif 22<rsi<46-v*1.5:vote=-1
        elif f==2:vote=_vote(gap+longgap*(.2+v*.08),scale*(.000004+v*.000004))
        elif f==3:
            edge=.54+v*.025
            if pos>edge:vote=1
            elif pos<1-edge:vote=-1
        elif f==4:
            if cl[-1]>cl[-2] and hi[-1]>=hi[-2]:vote=1
            elif cl[-1]<cl[-2] and lo[-1]<=lo[-2]:vote=-1
        elif f==5:
            edge=.08+v*.065
            if body>edge:vote=1
            elif body < -edge:vote=-1
        elif vr<3.2+v*.2:
            t=scale*(.000005+v*.000005)
            if mom5>t and drift>0:vote=1
            elif mom5 < -t and drift<0:vote=-1
        if vote>0:cu+=1
        elif vote<0:cd+=1
    sa=su+sd; ca=cu+cd
    sw="UP" if su>sd else "DOWN" if sd>su else "WAIT"
    cw="UP" if cu>cd else "DOWN" if cd>cu else "WAIT"
    same=sw!="WAIT" and sw==cw
    sagr=max(su,sd)/max(1,sa); cagr=max(cu,cd)/max(1,ca)
    confidence=round(100*(.4*sagr+.6*cagr)) if same else 0
    enough=(sa>=(8 if n<8 else 12) and ca>=(18 if n<8 else 25))
    strong=sagr>=.58 and cagr>=.60 and confidence>=60
    direction=sw if same and enough and strong else "WAIT"
    if direction=="WAIT":
        status="WAIT"; reason="UP/DOWN votes mixed or weak; waiting for clearer confirmation"; confidence=0
    elif n<8:
        status="PREVIEW"; confidence=min(confidence,69); reason=f"Preliminary {direction} bias; {n}/8 candles"
    else:
        status="CONFIRMED"; reason=f"Scanner and confirmation agree: {direction}"
    out.update({"scanner_up":su,"scanner_down":sd,"confirmation_up":cu,"confirmation_down":cd,
        "scanner_active":sa,"confirmation_active":ca,"scanner_agreement":round(sagr*100),
        "confirmation_agreement":round(cagr*100),"confidence":confidence,"status":status,
        "direction":direction,"signal":direction,"reason":reason,"rsi":round(rsi,1),
        "volatility_ratio":round(vr,2),"latest_close":cl[-1]})
    return out

def analyze_pair(asset,feed,period=60):
    return _analyse(asset,_get_candles(feed,asset,period),period)

def scan_all(assets=None,feed=None,engine="hybrid",top=300,include_neutral=True,period=60,**kwargs):
    results=[]
    for asset in list(assets or []):
        try:r=analyze_pair(asset,feed,period)
        except Exception as e:
            r={"asset":asset,"pair":asset,"status":"WAIT","direction":"WAIT","signal":"WAIT","confidence":0,
               "candles":0,"required_candles":8,"latest_candle_ts":None,"reason":str(e),
               "scanner_up":0,"scanner_down":0,"confirmation_up":0,"confirmation_down":0}
        results.append(r)
    results.sort(key=lambda x:(x.get("status")=="CONFIRMED",x.get("confidence",0)),reverse=True)
    return {"engine":"30 SCANNER + 70 CONFIRMATION","sensor_count":100,"scanner_count":30,
            "confirmation_count":70,"results":results[:top],
            "signals":[x for x in results if x.get("status")=="CONFIRMED"],
            "previews":[x for x in results if x.get("status")=="PREVIEW"],
            "scan_meta":{"assets":len(assets or []),"period":period,"scanned_at":int(time.time())}}
analyze=analyze_pair