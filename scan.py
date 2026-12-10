#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QX QUANT - 16-FAMILY CONSENSUS SCANNER
Signal-only. Uses CLOSED candles only. No broker login or auto trading.
The 16 entries are transparent technical-analysis families, not 16 trained
machine-learning models. Confidence is a heuristic score, not win probability.
Candle format: [timestamp, open, close, high, low]
"""

from __future__ import annotations

import argparse
import json
import math
import os
import time

from candle_store import CandleStore, PERIODS
from analysis import Analysis
from payout import DEFAULT_PAYOUT

PERIOD_LABEL = {60: "M1", 300: "M5", 900: "M15"}

ENGINE_NAMES = [
    "trend", "ema", "momentum", "rsi", "macd", "price_action",
    "candle_pattern", "breakout", "support_resistance", "bollinger",
    "volatility", "adx_proxy", "multi_candle", "market_regime",
    "reversal", "discipline",
]

MIN_CANDLES = 60
MIN_READY = 12
MIN_AGREEMENT = 0.70
MIN_CONFIDENCE = 0.62


def _num(v):
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def parse_periods(spec):
    if not spec or str(spec).strip().lower() == "all":
        return list(PERIODS)
    try:
        return [int(x.strip()) for x in str(spec).split(",") if x.strip()] or list(PERIODS)
    except ValueError as exc:
        raise SystemExit("Invalid period list") from exc


def _closed_candles(rows, period, now=None):
    now = time.time() if now is None else float(now)
    out = []
    for row in rows:
        if len(row) < 5:
            continue
        ts = _num(row[0])
        if ts is not None and ts + int(period) <= now:
            out.append(row)
    return out


def _ohlc(rows):
    o, c, h, l = [], [], [], []
    for row in rows:
        if len(row) < 5:
            raise ValueError("Expected [timestamp, open, close, high, low]")
        ts, op, cl, hi, lo = (_num(v) for v in row[:5])
        if None in (ts, op, cl, hi, lo):
            raise ValueError("Invalid candle values")
        if hi < max(op, cl) or lo > min(op, cl) or hi < lo:
            raise ValueError("Invalid OHLC values")
        o.append(op); c.append(cl); h.append(hi); l.append(lo)
    return o, c, h, l


def _ema(v, n):
    if len(v) < n:
        return None
    k = 2.0 / (n + 1)
    x = sum(v[:n]) / n
    for p in v[n:]:
        x = p * k + x * (1-k)
    return x


def _rsi(v, n=14):
    if len(v) <= n:
        return None
    d = [v[i] - v[i-1] for i in range(1, len(v))]
    gains = [max(x, 0) for x in d]
    losses = [max(-x, 0) for x in d]
    ag = sum(gains[:n]) / n
    al = sum(losses[:n]) / n
    for i in range(n, len(gains)):
        ag = (ag*(n-1)+gains[i])/n
        al = (al*(n-1)+losses[i])/n
    if al == 0:
        return 100.0 if ag else 50.0
    return 100 - 100/(1+ag/al)


def _vote(action, reason, strength=0.5):
    return {"action": action, "reason": reason, "confidence": round(max(0,min(1,strength))*100,1)}


def _side(score, threshold=0.0):
    if score > threshold:
        return "CALL"
    if score < -threshold:
        return "PUT"
    return "NEUTRAL"


def analyze_16(asset, period, candles):
    count = len(candles)
    if count < MIN_CANDLES:
        return Analysis(
            asset=asset, period=period, candles=count, enough=False,
            action="NEUTRAL", engine="qx16", confidence=0.0,
            values={"status":"WAIT","required":MIN_CANDLES,"available":count,
                    "engine_votes":{n:_vote("WAIT","Need more closed candles",0) for n in ENGINE_NAMES}},
            note=f"WAIT: {count}/{MIN_CANDLES} closed candles"
        )

    o,c,h,l = _ohlc(candles)
    votes = {}
    reasons = []
    last = c[-1]
    ranges = [max(0.0,h[i]-l[i]) for i in range(count)]
    atr = sum(ranges[-14:])/14
    avg_range = sum(ranges[-30:])/30
    body = c[-1]-o[-1]
    candle_range = max(1e-12,h[-1]-l[-1])
    body_ratio = abs(body)/candle_range
    e9,e21,e50 = _ema(c,9),_ema(c,21),_ema(c,50)
    rsi = _rsi(c)
    macd_now = (_ema(c,12) or last)-(_ema(c,26) or last)
    macd_prev = (_ema(c[:-1],12) or last)-(_ema(c[:-1],26) or last)
    momentum5 = last-c[-6]
    momentum10 = last-c[-11]
    hi20=max(h[-21:-1]); lo20=min(l[-21:-1])
    hi10=max(h[-11:-1]); lo10=min(l[-11:-1])
    mean20=sum(c[-20:])/20
    sd20=(sum((x-mean20)**2 for x in c[-20:])/20)**0.5
    upper=mean20+2*sd20; lower=mean20-2*sd20
    up_closes=sum(1 for i in range(-5,0) if c[i]>o[i])
    down_closes=sum(1 for i in range(-5,0) if c[i]<o[i])
    higher_highs=sum(1 for i in range(-5,-1) if h[i]>h[i-1])
    lower_lows=sum(1 for i in range(-5,-1) if l[i]<l[i-1])

    def put(name, score, why, strength=0.55, threshold=0):
        action=_side(score,threshold)
        votes[name]=_vote(action,why,strength if action!="NEUTRAL" else 0.25)
        if action!="NEUTRAL":
            reasons.append(name.upper()+": "+why)

    # 1-3: trend, EMA structure, momentum
    put("trend", (1 if last>e21 else -1)+(0.5 if e21>e50 else -0.5),
        "price/EMA21 and EMA21/EMA50 structure",0.72,0.25)
    put("ema", (1 if e9>e21 else -1)+(0.5 if last>e9 else -0.5),
        "EMA9/21 alignment and price confirmation",0.68,0.25)
    put("momentum", (1 if momentum5>0 else -1)+(0.5 if momentum10>0 else -0.5),
        "5 and 10 candle momentum",0.66,0.25)

    # 4-6: oscillator and MACD
    rscore=0
    if rsi is not None:
        if 52<=rsi<=68: rscore=1
        elif 32<=rsi<=48: rscore=-1
        elif rsi>75: rscore=-0.5
        elif rsi<25: rscore=0.5
    put("rsi",rscore,f"RSI={rsi:.1f}" if rsi is not None else "RSI unavailable",0.60,0.1)
    mscore=(1 if macd_now>0 else -1)+(0.5 if macd_now>macd_prev else -0.5)
    put("macd",mscore,"MACD direction and momentum",0.64,0.25)
    put("price_action",1 if body>0 and body_ratio>=0.55 else -1 if body<0 and body_ratio>=0.55 else 0,
        "closed candle body strength",min(0.9,body_ratio),0.1)

    # 7-10: pattern, breakout, levels, bands
    prev_o,prev_c=o[-2],c[-2]
    engulf_up=body>0 and prev_c<prev_o and c[-1]>=prev_o and o[-1]<=prev_c
    engulf_dn=body<0 and prev_c>prev_o and c[-1]<=prev_o and o[-1]>=prev_c
    hammer=(min(o[-1],c[-1])-l[-1])>2*abs(body) and (h[-1]-max(o[-1],c[-1]))<abs(body)
    star=(h[-1]-max(o[-1],c[-1]))>2*abs(body) and (min(o[-1],c[-1])-l[-1])<abs(body)
    pscore=1 if engulf_up or hammer else -1 if engulf_dn or star else 0
    put("candle_pattern",pscore,"engulfing / wick rejection pattern",0.58,0.1)
    put("breakout",1 if last>hi20 else -1 if last<lo20 else 0,
        "20-candle high/low breakout",0.72,0.1)
    level_score=1 if last>mean20 and last>c[-6] else -1 if last<mean20 and last<c[-6] else 0
    put("support_resistance",level_score,"price location versus recent range midpoint",0.55,0.1)
    bscore=1 if last>upper else -1 if last<lower else 0
    put("bollinger",bscore,"close outside 20-candle volatility band",0.65,0.1)

    # 11-16: volatility, trend-strength proxy, structure, regime, reversal, discipline
    vol_ratio=atr/max(1e-12,avg_range)
    put("volatility",1 if 0.85<=vol_ratio<=1.8 and body>0 else -1 if 0.85<=vol_ratio<=1.8 and body<0 else 0,
        f"ATR/range ratio {vol_ratio:.2f}; extreme volatility filtered",0.5,0.1)
    adx_proxy=abs(e9-e21)/max(1e-12,atr)
    put("adx_proxy",1 if adx_proxy>0.12 and e9>e21 else -1 if adx_proxy>0.12 and e9<e21 else 0,
        f"trend separation proxy {adx_proxy:.2f}",0.58,0.1)
    structure=1 if up_closes>=4 and higher_highs>=2 else -1 if down_closes>=4 and lower_lows>=2 else 0
    put("multi_candle",structure,"5-candle close and swing structure",0.68,0.1)
    regime= "TREND" if adx_proxy>0.16 else "RANGE"
    regime_score=1 if regime=="TREND" and e9>e21 else -1 if regime=="TREND" and e9<e21 else 0
    put("market_regime",regime_score,f"{regime} regime; trend direction checked",0.56,0.1)
    # Reversal is deliberately contrarian only at stretched levels with rejection.
    rev=1 if rsi is not None and rsi<28 and body>0 and last>c[-2] else -1 if rsi is not None and rsi>72 and body<0 and last<c[-2] else 0
    put("reversal",rev,"extreme RSI plus closed-candle reversal confirmation",0.57,0.1)
    discipline=1 if body>0 and body_ratio>0.35 and vol_ratio<2.2 else -1 if body<0 and body_ratio>0.35 and vol_ratio<2.2 else 0
    put("discipline",discipline,"avoid tiny-body and extreme-range entries",0.5,0.1)

    active=[v for v in votes.values() if v["action"] in ("CALL","PUT")]
    calls=sum(v["action"]=="CALL" for v in active)
    puts=sum(v["action"]=="PUT" for v in active)
    ready=len(votes)
    direction="CALL" if calls>puts else "PUT" if puts>calls else "NEUTRAL"
    agreeing=max(calls,puts)
    agreement=agreeing/max(1,len(active))
    balance=abs(calls-puts)/max(1,ready)
    # This is a heuristic strength metric, explicitly not a probability.
    confidence=min(0.95,0.45+0.35*agreement+0.20*balance) if active else 0.0
    conflict=abs(calls-puts)<3
    final="NEUTRAL"
    if ready>=MIN_READY and direction!="NEUTRAL" and agreement>=MIN_AGREEMENT and confidence>=MIN_CONFIDENCE and not conflict:
        final=direction
    note=(f"QX16 {final}: {agreeing}/{len(active)} active votes agree; "
          f"{calls} CALL / {puts} PUT. Heuristic score, not win probability.")
    return Analysis(
        asset=asset,period=period,candles=count,enough=(ready>=MIN_READY and final!="NEUTRAL"),
        action=final,score=round(confidence*100),bull=calls,bear=puts,
        reasons=reasons,values={
            "engine_votes":votes,"call_votes":calls,"put_votes":puts,
            "ready_engines":ready,"total_engines":len(ENGINE_NAMES),
            "agreement":round(agreement*100,1),
            "confidence_score":round(confidence*100,1),
            "confidence_type":"heuristic_not_probability",
            "rsi":round(rsi,2) if rsi is not None else None,
            "ema9":e9,"ema21":e21,"ema50":e50,"atr":atr,
            "volatility_ratio":round(vol_ratio,3),"regime":regime,
        },note=note,engine="qx16",confidence=confidence,regime=regime
    )


def analyze_hybrid(asset, period, candles, confidence_threshold=MIN_CONFIDENCE,
                   min_agreement=MIN_READY):
    return analyze_16(asset,period,candles)


def aggregate_engine_votes(rows):
    summary={n:{"CALL":0,"PUT":0,"NEUTRAL":0,"WAIT":0,"ERROR":0,"confidence":0.0}
             for n in ENGINE_NAMES}
    vals={n:[] for n in ENGINE_NAMES}
    for row in rows:
        votes=(row.get("values") or {}).get("engine_votes") or {}
        for name in ENGINE_NAMES:
            v=votes.get(name,{})
            action=str(v.get("action","WAIT")).upper()
            if action not in summary[name]: action="WAIT"
            summary[name][action]+=1
            x=_num(v.get("confidence"))
            if x is not None: vals[name].append(x)
    for n in ENGINE_NAMES:
        if vals[n]: summary[n]["confidence"]=round(sum(vals[n])/len(vals[n]),1)
    return summary


def entry_plan(period,last_time,now,expiry_candles=1):
    period=max(1,int(period))
    next_time=int(last_time)+period
    boundary=(int(now//period)+1)*period
    entry=max(next_time,boundary)
    expiry=entry+period*max(1,int(expiry_candles))
    return {"entry_at":entry,"expiry_at":expiry,
            "entry_in":max(0,int(entry-now)),
            "expires_in":max(0,int(expiry-now)),
            "expiry_candles":max(1,int(expiry_candles))}


def is_dead(candles,window=20):
    return len(candles)>=window and all(float(x[1])==float(x[2]) for x in candles[-window:])


def scan_all(store,periods=None,engine="hybrid",top=200,include_neutral=True,
             min_candles=0,expiry_candles=1,skip_dead=False,gate=False,
             gate_threshold=0.55,payout=DEFAULT_PAYOUT):
    periods=list(periods or PERIODS)
    try:
        pairs=store.series(min_candles=min_candles,periods=periods)
    except Exception as exc:
        return {"engine":"qx16","error":str(exc),"signals":[],"scanned":0,
                "ready":0,"waiting":0,"call_count":0,"put_count":0,"engine_votes":{}}
    now=time.time()
    signals=[]; errors=[]; vote_rows=[]; ready=waiting=dead=0
    for asset,period in pairs:
        try:
            raw=store.load(asset,period,limit=1000)
            candles=_closed_candles(raw,period,now)
            if not candles:
                waiting+=1
                continue
            if skip_dead and is_dead(candles):
                dead+=1
                continue
            result=analyze_16(asset,period,candles)
            values=result.values or {}
            vote_rows.append({"asset":asset,"period":period,"values":values})
            if result.enough: ready+=1
            else: waiting+=1
            action=result.action if result.action in ("CALL","PUT") else "NEUTRAL"
            if action=="NEUTRAL" and not include_neutral: continue
            plan=entry_plan(period,int(candles[-1][0]),now,expiry_candles) if result.enough else {
                "entry_at":None,"expiry_at":None,"entry_in":None,
                "expires_in":None,"expiry_candles":expiry_candles}
            direction="UP" if action=="CALL" else "DOWN" if action=="PUT" else "NEUTRAL"
            signals.append({
                "asset":asset,"symbol":asset,"period":period,
                "label":PERIOD_LABEL.get(period,str(period)+"s"),
                "action":action,"direction":direction,"signal":direction,
                "display_signal":direction,"score":result.score,
                "bull":result.bull,"bear":result.bear,"regime":result.regime,
                "confidence":result.confidence,"candles":result.candles,
                "reasons":result.reasons,"reason":"; ".join(result.reasons),
                "note":result.note,"values":values,"gate":None,
                "enough":result.enough,"type":"QX16 CONSENSUS",**plan
            })
        except Exception as exc:
            msg=f"{asset} {period}: {exc!r}"
            errors.append(msg); print("PAIR SCAN ERROR:",msg,flush=True)
    signals.sort(key=lambda x:(x["action"] not in ("CALL","PUT"),-float(x.get("confidence") or 0)))
    calls=sum(x["action"]=="CALL" for x in signals)
    puts=sum(x["action"]=="PUT" for x in signals)
    return {
        "engine":"qx16","periods":periods,"now":int(now),"scanned":len(pairs),
        "ready":ready,"waiting":waiting,"dead":dead,"call_count":calls,
        "put_count":puts,"signal_count":calls+puts,
        "engine_votes":aggregate_engine_votes(vote_rows),"errors":errors[:20],
        "history":[],"message":"NO CANDLES IN DATABASE" if not pairs else
        "WAITING FOR CLOSED CANDLES" if ready==0 else f"QX16 SCAN COMPLETE: {ready} confirmed pairs",
        "gate":False,"gated_out":0,"signals":signals[:top] if top else signals
    }


def main():
    ap=argparse.ArgumentParser(description="QX Quant 16-family OTC scanner")
    ap.add_argument("periods",nargs="?",default="60")
    ap.add_argument("--db",default=os.environ.get("CANDLE_DB","data/candles.db"))
    ap.add_argument("--top",type=int,default=200)
    ap.add_argument("--engine",default="hybrid")
    ap.add_argument("--all",action="store_true")
    ap.add_argument("--watch",action="store_true")
    args=ap.parse_args()
    if not os.path.exists(args.db): raise SystemExit("Candle database not found: "+args.db)
    store=CandleStore(args.db)
    try:
        while True:
            report=scan_all(store,parse_periods(args.periods),engine=args.engine,
                            top=args.top,include_neutral=args.all)
            print(json.dumps(report,indent=2,default=str),flush=True)
            if not args.watch: break
            time.sleep(15)
    except KeyboardInterrupt:
        print("Scanner stopped")
    finally:
        store.close()


if __name__=="__main__":
    main()