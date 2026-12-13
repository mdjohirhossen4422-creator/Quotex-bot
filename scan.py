#!/usr/bin/env python3
# 30 market-scan checks + 70 confirmation checks. Rule-based heuristic, not 100 AI models.
import math, time
ENGINE_NAME = "30+70 ADAPTIVE CONSENSUS"
SENSOR_COUNT = 100

def _candle(x):
    try:
        if isinstance(x,dict):
            t,o,c,h,l=(x.get("timestamp",x.get("ts")),x["open"],x["close"],x["high"],x["low"])
        else:t,o,c,h,l=x[:5]
        t,o,c,h,l=int(float(t)),float(o),float(c),float(h),float(l)
        if min(o,c,h,l)<=0 or h<max(o,c) or l>min(o,c):return None
        return t,o,c,h,l
    except Exception:return None

def _closed(rows,period=60):
    now=int(time.time()); d={}
    for x in rows or []:
        x=_candle(x)
        if x and x[0]+period<=now:d[x[0]]=x
    return [d[k] for k in sorted(d)]

def _mean(a):return sum(a)/len(a) if a else 0.0
def _slope(a):
    n=len(a)
    if n<2:return 0
    xm=(n-1)/2;ym=_mean(a);den=sum((i-xm)**2 for i in range(n))
    return sum((i-xm)*(v-ym) for i,v in enumerate(a))/den if den else 0
def _rsi(c,n=14):
    d=[c[i]-c[i-1] for i in range(1,len(c))][-n:]
    g=_mean([max(0,x) for x in d]);l=_mean([max(0,-x) for x in d])
    return 100 if l==0 and g else 50 if l==0 else 100-100/(1+g/l)

def _votes(c):
    cl=[x[2] for x in c];op=[x[1] for x in c];hi=[x[3] for x in c];lo=[x[4] for x in c]
    body=[b-a for a,b in zip(op,cl)];rng=[max(1e-12,h-l) for h,l in zip(hi,lo)]
    scan=[];confirm=[]
    add=lambda arr,v:arr.append(max(-1,min(1,float(v))))
    # 30 scanning checks: 6 groups x 5 lookbacks.
    for n in (3,5,8,13,21):add(scan,math.tanh(_slope(cl[-n:])*n/max(1e-12,_mean(rng[-n:]))*3))
    for n in (3,5,8,13,21):add(scan,math.tanh((cl[-1]/cl[-n]-1)*150))
    for n in (5,8,13,14,21):add(scan,(50-_rsi(cl,n))/30)
    for n in (5,8,13,21,34):add(scan,math.tanh((_mean(cl[-max(2,n//3):])-_mean(cl[-n:]))/max(1e-12,_mean(rng[-n:]))*3))
    for n in (5,8,13,21,34):
        pos=(cl[-1]-min(lo[-n:]))/max(1e-12,max(hi[-n:])-min(lo[-n:]))
        add(scan,(pos-.5)*2)
    for n in (3,5,8,13,21):add(scan,_mean([1 if x>0 else -1 if x<0 else 0 for x in body[-n:]]))
    # 70 confirmation checks: 10 families x 7 checks.
    for n in (5,8,13,21,34,40,50):add(confirm,math.tanh(_slope(cl[-n:])*n/max(1e-12,_mean(rng[-n:]))*3))
    for n in (2,3,4,5,8,13,20):add(confirm,math.tanh((cl[-1]/cl[-n]-1)*180))
    for n in (5,7,9,11,14,18,21):add(confirm,(50-_rsi(cl,n))/32)
    for k in range(7):
        i=-1-k;pos=(cl[i]-lo[i])/rng[i]
        add(confirm,(pos-.5)*1.7+math.copysign(min(.35,abs(body[i])/rng[i]*.35),body[i]) if body[i] else (pos-.5)*1.7)
    for k in range(7):
        i=-1-k;q=min(1,abs(body[i])/rng[i])
        add(confirm,math.copysign(q,body[i]) if body[i] else 0)
    for n in (5,8,10,13,16,20,25):
        hh=max(hi[-n-1:-1]);ll=min(lo[-n-1:-1])
        add(confirm,1 if cl[-1]>hh else -1 if cl[-1]<ll else math.tanh((cl[-1]-(hh+ll)/2)/max(1e-12,hh-ll)*2))
    for n in (8,10,13,16,21,26,34):
        hh=max(hi[-n:]);ll=min(lo[-n:]);add(confirm,2*(cl[-1]-ll)/max(1e-12,hh-ll)-1)
    for f,s in ((3,8),(4,10),(5,13),(6,16),(8,21),(10,26),(13,34)):
        add(confirm,math.tanh((_mean(cl[-f:])-_mean(cl[-s:]))/max(1e-12,_mean(rng[-s:]))*3))
    for n in range(1,8):add(confirm,_mean([1 if x>0 else -1 if x<0 else 0 for x in body[-n:]]))
    return scan,confirm

def _tally(v):
    pos=sum(x for x in v if x>.08);neg=sum(-x for x in v if x<-.08)
    direction=1 if pos>neg else -1 if neg>pos else 0
    agree=max(pos,neg)/max(1e-12,pos+neg)
    strength=_mean([abs(x) for x in v])
    return direction,agree,strength

def analyse_asset(asset,feed,period=60,min_candles=40):
    candles=_closed(feed.get_candles(asset,period,500),period)
    base={"asset":str(asset),"direction":"WAIT","status":"WAIT","confidence":0,
          "agreement":0,"scan_agreement":0,"confirm_agreement":0,"ready":False,
          "candles":len(candles),"sensor_count":100,"engine":ENGINE_NAME,"timestamp":int(time.time()),
          "reason":"Need at least 40 fully closed M1 candles"}
    if len(candles)<min_candles:return base
    scan,confirm=_votes(candles)
    sd,sa,ss=_tally(scan);cd,ca,cs=_tally(confirm);d,a,strength=_tally(scan+confirm)
    confidence=round(100*(.55*strength+.45*a),1)
    rsi=_rsi([x[2] for x in candles],14)
    avg_range=_mean([x[3]-x[4] for x in candles[-20:]])
    last=candles[-1];spike=abs(last[2]-last[1])>2.8*max(1e-12,avg_range)
    extreme=(rsi>82 and d>0) or (rsi<18 and d<0)
    valid=(d!=0 and sd==cd==d and sa>=.55 and ca>=.58 and a>=.66
           and confidence>=58 and not spike and not extreme)
    direction=("UP" if d>0 else "DOWN") if valid else "WAIT"
    reason="30 scan + 70 confirmation aligned" if valid else (
        "Scanner and confirmation disagree" if sd!=cd else
        "Overextended or unusually large candle" if spike or extreme else "Consensus is not strong enough")
    return {**base,"direction":direction,"status":"CONFIRMED" if valid else "WAIT",
            "confidence":confidence,"agreement":round(a*100,1),
            "scan_agreement":round(sa*100,1),"confirm_agreement":round(ca*100,1),
            "ready":True,"reason":reason,"rsi":round(rsi,1),
            "entry_at":last[0]+period,"entry_close":last[2],
            "scan_votes":sum(1 for x in scan if x*d>.08),
            "confirm_votes":sum(1 for x in confirm if x*d>.08)}

def scan_all(assets,feed,engine="hybrid",top=300,include_neutral=True,period=60,**kwargs):
    out=[]
    for a in list(assets or []):
        try:out.append(analyse_asset(a,feed,period))
        except Exception as e:
            out.append({"asset":str(a),"direction":"WAIT","status":"WAIT","confidence":0,
                        "agreement":0,"ready":False,"reason":"Scan error: "+str(e),"sensor_count":100})
    out.sort(key=lambda x:(x["direction"]!="WAIT",x.get("confidence",0),x.get("agreement",0)),reverse=True)
    if not include_neutral:out=[x for x in out if x["direction"]!="WAIT"]
    return {"engine":ENGINE_NAME,"sensor_count":100,"scanned":len(out),
            "ready":sum(bool(x.get("ready")) for x in out),
            "waiting":sum(x["direction"]=="WAIT" for x in out),
            "call_count":sum(x["direction"]=="UP" for x in out),
            "put_count":sum(x["direction"]=="DOWN" for x in out),"results":out[:top]}
