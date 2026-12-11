#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QX 100-Sensor Adaptive Hybrid Scanner.
Signal-only. The 100 votes are parameterized technical sensors, not 100 independent AIs.
No win-rate or profit guarantee. Closed candles only.
"""
from __future__ import annotations
import json, math, os
from dataclasses import dataclass, asdict

try:
    from candle_store import PERIODS
except Exception:
    PERIODS = [60]

SENSOR_COUNT = 100
FAMILIES = ("trend","momentum","rsi","macd","breakout","candle","structure","volatility","mean_reversion","tick_pressure")
WEIGHTS_PATH = os.environ.get("AI_WEIGHTS_PATH", "data/ai_sensor_weights.json")
MIN_CANDLES = 30
MIN_AGREEMENT = 0.56
MIN_CONFIDENCE = 0.52

@dataclass
class Analysis:
    enough: bool = False
    action: str = "NEUTRAL"
    direction: str = "WAIT"
    confidence: float = 0.0
    agreement: float = 0.0
    calls: int = 0
    puts: int = 0
    neutral: int = SENSOR_COUNT
    ready: int = 0
    total: int = SENSOR_COUNT
    reason: str = "WAIT — NOT ENOUGH COMPLETED CANDLES"
    values: dict | None = None
    def to_dict(self): return asdict(self)

def _get(x, *keys, default=None):
    if isinstance(x, dict):
        for k in keys:
            if k in x: return x[k]
    for k in keys:
        if hasattr(x,k): return getattr(x,k)
    return default

def _num(v, default=None):
    try:
        n=float(v)
        return n if math.isfinite(n) else default
    except (TypeError,ValueError): return default

def _normalize_candles(raw):
    if raw is None: return []
    if isinstance(raw,dict): raw=raw.get("candles",[raw])
    out=[]
    for x in raw:
        # CandleStore rows: [timestamp, open, close, high, low]
        if isinstance(x,(list,tuple)) and len(x)>=5:
            ts,o,c,h,l=x[:5]
        else:
            ts=_get(x,"timestamp","time","ts",default=0)
            o=_get(x,"open","o"); c=_get(x,"close","c")
            h=_get(x,"high","h"); l=_get(x,"low","l")
        ts=_num(ts,0); o=_num(o); c=_num(c); h=_num(h); l=_num(l)
        if None in (o,c,h,l) or min(o,c,h,l)<=0: continue
        h=max(h,o,c); l=min(l,o,c)
        out.append({"timestamp":ts,"open":o,"close":c,"high":h,"low":l})
    out.sort(key=lambda z:z["timestamp"])
    dedup={}
    for i,x in enumerate(out):
        dedup[x["timestamp"] if x["timestamp"] else ("row",i)]=x
    return list(dedup.values())

def _ema(v,p):
    if len(v)<p:return None
    a=2/(p+1); r=sum(v[:p])/p
    for z in v[p:]:r=z*a+r*(1-a)
    return r

def _rsi(v,p=14):
    if len(v)<p+1:return None
    d=[v[i]-v[i-1] for i in range(1,len(v))][-p:]
    g=sum(max(x,0) for x in d)/p; loss=sum(max(-x,0) for x in d)/p
    if loss==0:return 100.0 if g else 50.0
    return 100-100/(1+g/loss)

def _weights():
    try:
        with open(WEIGHTS_PATH,encoding="utf-8") as f: data=json.load(f)
        return {k:max(.5,min(1.5,float(data.get(k,1)))) for k in FAMILIES}
    except Exception:return {k:1.0 for k in FAMILIES}

def _save_weights(w):
    try:
        os.makedirs(os.path.dirname(WEIGHTS_PATH) or ".",exist_ok=True)
        tmp=WEIGHTS_PATH+".tmp"
        with open(tmp,"w",encoding="utf-8") as f:json.dump(w,f,indent=2)
        os.replace(tmp,WEIGHTS_PATH)
    except Exception:pass

def _learn_outcome(asset, latest, prior):
    if not prior or not latest:return
    if prior.get("evaluated_ts")==latest["timestamp"]:return
    entry=prior.get("entry_close"); direction=prior.get("direction")
    if entry is None or direction not in ("CALL","PUT"):return
    move=latest["close"]-float(entry)
    if move==0:return
    weights=_weights()
    for fam,vote in prior.get("family_votes",{}).items():
        if fam not in weights or vote not in ("CALL","PUT"):continue
        good=(move>0 and vote=="CALL") or (move<0 and vote=="PUT")
        weights[fam]=max(.5,min(1.5,weights[fam]+(.015 if good else -.012)))
    _save_weights(weights)
    try:
        os.makedirs("data",exist_ok=True)
        with open("data/ai_sensor_results.jsonl","a",encoding="utf-8") as f:
            f.write(json.dumps({"asset":asset,"direction":direction,"won":
                ((move>0 and direction=="CALL") or (move<0 and direction=="PUT")),
                "entry":entry,"exit":latest["close"],"timestamp":latest["timestamp"]})+"\n")
    except Exception:pass

def _sensor_votes(c):
    closes=[x["close"] for x in c]; highs=[x["high"] for x in c]; lows=[x["low"] for x in c]
    last=c[-1]; body=last["close"]-last["open"]
    rng=max(last["high"]-last["low"],1e-12); body_ratio=min(1,abs(body)/rng)
    close_pos=(last["close"]-last["low"])/rng
    votes=[]; families={}
    def push(fam,d,strength=.58):
        if d in ("CALL","PUT"):
            votes.append({"family":fam,"vote":d,"strength":max(.1,min(1,float(strength)))})
    for p in (5,7,9,12,15,18,21,26,34,50):
        e=_ema(closes,p); push("trend","CALL" if e and closes[-1]>e else "PUT" if e and closes[-1]<e else None)
    for n in (2,3,4,5,6,7,8,9,10,12):
        d=closes[-1]-closes[-min(n+1,len(closes))]
        push("momentum","CALL" if d>0 else "PUT" if d<0 else None,.62)
    for p in (7,9,10,12,14,16,18,20,22,24):
        r=_rsi(closes,p)
        push("rsi","CALL" if r is not None and 52<=r<=72 else "PUT" if r is not None and 28<=r<=48 else None,.62)
    for fast,slow in ((5,13),(6,15),(7,17),(8,18),(9,21),(10,22),(12,26),(13,30),(15,34),(18,40)):
        a,b=_ema(closes,fast),_ema(closes,slow)
        push("macd","CALL" if a and b and a>b else "PUT" if a and b and a<b else None,.65)
    for n in (5,6,7,8,9,10,12,14,16,20):
        hi=max(highs[-n-1:-1]); lo=min(lows[-n-1:-1])
        push("breakout","CALL" if closes[-1]>hi else "PUT" if closes[-1]<lo else None,.78)
    for t in (.50,.55,.60,.65,.70,.75,.80,.85,.90,.95):
        d="CALL" if body>0 and close_pos>=t else "PUT" if body<0 and close_pos<=(1-t) else None
        push("candle",d,body_ratio)
    for n in (2,3,4,5,6,7,8,9,10,12):
        hh=closes[-1]>max(highs[-n-1:-1]); ll=closes[-1]<min(lows[-n-1:-1])
        push("structure","CALL" if hh else "PUT" if ll else None,.7)
    for n in (3,4,5,6,7,8,9,10,12,14):
        base=sum(c[i]["high"]-c[i]["low"] for i in range(-n-1,-1))/n
        push("volatility","CALL" if rng>base*1.2 and body>0 else "PUT" if rng>base*1.2 and body<0 else None,.66)
    for n in (5,6,7,8,9,10,12,14,16,20):
        hi=max(highs[-n:]); lo=min(lows[-n:]); pos=(closes[-1]-lo)/max(hi-lo,1e-12)
        push("mean_reversion","CALL" if pos<.15 and body>0 else "PUT" if pos>.85 and body<0 else None,.57)
    for n in (2,3,4,5,6,7,8,9,10,12):
        seg=c[-n:]; up=sum(x["close"]>x["open"] for x in seg); dn=sum(x["close"]<x["open"] for x in seg)
        push("tick_pressure","CALL" if up/n>=.65 else "PUT" if dn/n>=.65 else None,.6)
    weights=_weights()
    for fam in FAMILIES:
        group=[x for x in votes if x["family"]==fam]
        if group:
            a=sum(x["strength"] for x in group if x["vote"]=="CALL")
            b=sum(x["strength"] for x in group if x["vote"]=="PUT")
            families[fam]="CALL" if a>b else "PUT" if b>a else "NEUTRAL"
    wc=sum(weights[x["family"]]*x["strength"] for x in votes if x["vote"]=="CALL")
    wp=sum(weights[x["family"]]*x["strength"] for x in votes if x["vote"]=="PUT")
    return votes,families,wc,wp,weights

def analyze_100(candles,min_candles=MIN_CANDLES):
    data=_normalize_candles(candles); n=len(data)
    if n<min_candles:return Analysis(reason=f"WAIT — {n}/{min_candles} COMPLETED M1 CANDLES")
    votes,families,wc,wp,weights=_sensor_votes(data)
    calls=sum(x["vote"]=="CALL" for x in votes); puts=sum(x["vote"]=="PUT" for x in votes)
    ready=len(votes); winner="CALL" if wc>wp else "PUT" if wp>wc else "NEUTRAL"
    agreement=max(wc,wp)/max(wc+wp,1e-9)
    winning=[x["strength"] for x in votes if x["vote"]==winner]
    strength=sum(winning)/len(winning) if winning else 0
    fams=[v for v in families.values() if v in ("CALL","PUT")]
    fam_agree=sum(v==winner for v in fams)/len(fams) if fams and winner!="NEUTRAL" else 0
    confidence=min(1,.55*agreement+.25*strength+.20*fam_agree)
    action=winner if winner!="NEUTRAL" and agreement>=MIN_AGREEMENT and confidence>=MIN_CONFIDENCE and fam_agree>=.6 else "NEUTRAL"
    direction="UP" if action=="CALL" else "DOWN" if action=="PUT" else "WAIT"
    reason=(f"{action} — {max(calls,puts)}/{ready} active sensors; {fam_agree:.0%} family agreement"
            if action!="NEUTRAL" else f"WAIT — sensor agreement {agreement:.0%}; family agreement {fam_agree:.0%}")
    return Analysis(True,action,direction,round(confidence,3),round(agreement,3),calls,puts,
        SENSOR_COUNT-ready,ready,SENSOR_COUNT,reason,{"sensor_votes":votes,"family_votes":families,
        "family_weights":weights,"family_agreement":round(fam_agree,3)})

def analyze_hybrid(candles,confidence_threshold=MIN_CONFIDENCE,min_agreement=MIN_AGREEMENT):
    r=analyze_100(candles)
    if r.action in ("CALL","PUT") and (r.confidence<confidence_threshold or r.agreement<min_agreement):
        r.action="NEUTRAL";r.direction="WAIT";r.reason="WAIT — ADAPTIVE CONSENSUS FILTER"
    return r

def _parse_series_item(x):
    if isinstance(x,dict):return _get(x,"asset","symbol","pair","name"),int(_get(x,"period","timeframe",default=60) or 60)
    if isinstance(x,(list,tuple)) and len(x)>=2:return x[0],int(x[1] or 60)
    return None,60

def _load_series(store,asset,period,limit=500):
    try:raw=store.load(asset,period,limit=limit)
    except TypeError:
        try:raw=store.load(asset,period,limit)
        except TypeError:raw=store.load(asset,period)
    return _normalize_candles(raw)

def scan_all(store,periods=None,engine="adaptive",top=200,include_neutral=True,**kwargs):
    selected=[int(x) for x in (periods or PERIODS or [60])]
    try:
        try:series=store.series(min_candles=0)
        except TypeError:series=store.series()
    except Exception as exc:
        return {"engine":"100-SENSOR ADAPTIVE HYBRID","periods":selected,"scanned":0,"ready":0,
                "waiting":0,"signal_count":0,"signals":[],"error":f"STORE SERIES ERROR: {exc}"}
    available=[]
    for x in series or []:
        asset,period=_parse_series_item(x)
        if asset and period in selected:available.append((str(asset),period))
    rows=[];scanned=ready=waiting=0;errors=[]
    for asset,period in available:
        scanned+=1
        try:
            candles=_load_series(store,asset,period); count=len(candles)
            if count<MIN_CANDLES:
                waiting+=1
                if include_neutral:
                    rows.append({"symbol":asset,"asset":asset,"pair":asset,"period":period,"action":"NEUTRAL",
                      "signal":"WAIT","direction":"WAIT","confidence":0,"score":0,"agreement":0,
                      "candles":count,"enough":False,"ready":False,"reason":f"WAIT — {count}/{MIN_CANDLES} COMPLETED CANDLES",
                      "engine_votes":{},"values":{}})
                continue
            result=analyze_hybrid(candles);ready+=1;values=result.values or {};action=result.action
            rows.append({"symbol":asset,"asset":asset,"pair":asset,"period":period,"action":action,
              "signal":result.direction,"direction":result.direction,"score":result.confidence,
              "confidence":result.confidence,"agreement":result.agreement,"calls":result.calls,
              "puts":result.puts,"bull":result.calls,"bear":result.puts,"neutral":result.neutral,
              "ready":True,"enough":True,"ready_engines":result.ready,"total_engines":SENSOR_COUNT,
              "candles":count,"reason":result.reason,"note":result.reason,"values":values,
              "engine_votes":values.get("family_votes",{}),"entry":{"type":"next_candle","expiry_candles":1},
              "expiry_candles":1,"entry_at":candles[-1]["timestamp"],"entry_close":candles[-1]["close"]})
            # Evaluate prior signal only after a newer completed candle exists.
            try:
                path="data/ai_sensor_pending.json";os.makedirs("data",exist_ok=True)
                try:
                    with open(path,encoding="utf-8") as f:pending=json.load(f)
                except Exception:pending={}
                old=pending.get(asset)
                if old and old.get("entry_at")!=candles[-1]["timestamp"] and old.get("evaluated_ts")!=candles[-1]["timestamp"]:
                    _learn_outcome(asset,candles[-1],old)
                    old["evaluated_ts"]=candles[-1]["timestamp"]
                    pending[asset]=old
                if action in ("CALL","PUT"):
                    pending[asset]={"entry_at":candles[-1]["timestamp"],"entry_close":candles[-1]["close"],
                                    "direction":action,"family_votes":values.get("family_votes",{})}
                tmp=path+".tmp"
                with open(tmp,"w",encoding="utf-8") as f:json.dump(pending,f)
                os.replace(tmp,path)
            except Exception:pass
        except Exception as exc:
            waiting+=1;errors.append(f"{asset}/{period}: {exc}")
            if include_neutral:rows.append({"symbol":asset,"asset":asset,"period":period,"action":"NEUTRAL",
              "signal":"WAIT","direction":"WAIT","confidence":0,"candles":0,"enough":False,
              "ready":False,"reason":f"SCAN ERROR: {exc}","values":{},"engine_votes":{}})
    rows.sort(key=lambda r:(r.get("action") in ("CALL","PUT"),r.get("confidence",0),r.get("agreement",0)),reverse=True)
    if top and int(top)>0:rows=rows[:int(top)]
    calls=sum(r.get("action")=="CALL" for r in rows);puts=sum(r.get("action")=="PUT" for r in rows)
    return {"engine":"100-SENSOR ADAPTIVE HYBRID","sensor_count":SENSOR_COUNT,"families":list(FAMILIES),
            "periods":selected,"scanned":scanned,"ready":ready,"waiting":waiting,
            "call_count":calls,"put_count":puts,"signal_count":calls+puts,"signals":rows,
            "errors":errors[:20],"min_candles":MIN_CANDLES,
            "message":"ADAPTIVE ANALYSIS ONLY — SCORE IS NOT A WIN PROBABILITY; NO GUARANTEED RETURNS"}

def analyze_16(candles,min_candles=MIN_CANDLES):
    return analyze_100(candles,min_candles)

if __name__=="__main__":
    import argparse
    from candle_store import CandleStore
    ap=argparse.ArgumentParser();ap.add_argument("--periods",default="60");ap.add_argument("--top",type=int,default=200)
    a=ap.parse_args();db=CandleStore()
    try:print(json.dumps(scan_all(db,[int(x) for x in a.periods.split(",")],top=a.top),ensure_ascii=False,indent=2))
    finally:
        close=getattr(db,"close",None)
        if callable(close):close()