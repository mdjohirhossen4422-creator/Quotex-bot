#!/usr/bin/env python3
# Mobile M1 OTC signal-only dashboard. No auto trading.
import os,json,time,threading,traceback
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.parse import urlparse,parse_qs
from candle_store import CandleStore,MultiFeed
import scan

PORT=int(os.environ.get("PORT","10000"))
store=CandleStore()
class App:
    def __init__(self):
        self.lock=threading.RLock();self.feed=None;self.running=True;self.busy=False
        self.results=[];self.meta={};self.error=None;self.last_scan=0
        threading.Thread(target=self.feed_loop,daemon=True).start()
    def feed_loop(self):
        while self.running:
            if self.feed is None:
                try:
                    self.feed=MultiFeed(periods=[60],store=store,wait_instruments=75,verbose=True)
                    self.error=None
                except Exception as e:
                    self.error=str(e);print("FEED ERROR:",e,flush=True);time.sleep(20);continue
            try:
                if not self.feed.status()["connected"]:
                    self.feed.close();self.feed=None;time.sleep(15)
                else:time.sleep(2)
            except Exception as e:
                self.error=str(e)
                try:self.feed.close()
                except Exception:pass
                self.feed=None;time.sleep(15)
    def trigger(self):
        with self.lock:
            if self.busy:return False
            self.busy=True
        threading.Thread(target=self.run_scan,daemon=True).start()
        return True
    def run_scan(self):
        try:
            if not self.feed:raise RuntimeError("Market feed is not connected yet")
            data=scan.scan_all(self.feed.assets,self.feed,top=300,include_neutral=True,period=60)
            with self.lock:
                self.results=data["results"];self.meta={k:v for k,v in data.items() if k!="results"}
                self.last_scan=int(time.time());self.error=None
        except Exception as e:
            self.error=str(e);traceback.print_exc()
        finally:
            with self.lock:self.busy=False
    def state(self):
        with self.lock:
            fs=self.feed.status() if self.feed else {"connection":"DISCONNECTED","pairs":0,"assets":[],"ticks":0,"error":self.error}
            signals=[x for x in self.results if x.get("direction") in ("UP","DOWN")]
            return {"running":self.running,"busy":self.busy,"connection":fs.get("connection"),
                "timeframe":"M1","engine":scan.ENGINE_NAME,"sensor_count":100,
                "scanner_count":30,"confirmation_count":70,"pairs":fs.get("pairs",0),
                "assets":fs.get("assets",[]),"ticks":fs.get("ticks",0),
                "candles":store.count(period=60),"signal_count":len(signals),
                "signals":signals,"results":self.results[:100],"scan_meta":self.meta,
                "last_scan":self.last_scan,"error":self.error or fs.get("error"),
                "message":"Technical scores are not win probabilities."}
app=App()

PAGE = r"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>QUOTEX ULTRA AI PRO</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#08111f;color:#edf4ff;font:15px system-ui}header{padding:18px;background:#101d30}h2{margin:0;font-size:21px}.wrap{max-width:900px;margin:auto;padding:12px}.grid{display:grid;grid-template-columns:1fr 1fr;gap:9px}.card{background:#111f33;border:1px solid #263c59;border-radius:14px;padding:14px;margin:9px 0}.num{font-size:23px;font-weight:850}.muted{color:#9db0c8}.btn{width:100%;padding:17px;border:0;border-radius:13px;background:#e8b83e;color:#171717;font-size:18px;font-weight:900;margin:10px 0}.sig{padding:14px;margin:9px 0;border-radius:12px;background:#17283f}.up{border-left:6px solid #20d38a}.down{border-left:6px solid #ff6477}.wait{border-left:6px solid #e8b83e}.big{font-size:25px;font-weight:900}.line{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap}.pair{display:flex;justify-content:space-between;padding:9px 0;border-bottom:1px solid #263c59}.error{color:#ff9aa4;overflow-wrap:anywhere}.list{max-height:420px;overflow:auto}
</style></head><body><header><h2>QUOTEX ULTRA AI PRO</h2><span class="muted">OTC • M1 • 30 SCAN + 70 CONFIRM • SIGNAL ONLY</span></header>
<div class="wrap"><div class="grid">
<div class="card">CONNECTION<div class="num" id="conn">...</div></div><div class="card">OTC PAIRS<div class="num" id="pairs">0</div></div>
<div class="card">LIVE TICKS<div class="num" id="ticks">0</div></div><div class="card">M1 CANDLES<div class="num" id="candles">0</div></div></div>
<button class="btn" id="start" onclick="startScan()">⭐ START / GENERATE SIGNAL</button>
<div class="card"><div class="line"><b>LIVE SIGNALS</b><span id="scanstatus" class="muted">Ready</span></div><div id="signals" class="muted">Press START to scan.</div></div>
<div class="card"><b>ENGINE</b><p class="muted">30 market scan checks + 70 confirmation checks. Rule-based sensors, not 100 independent AI models.</p><div class="grid"><div>Scanner<div class="num">30</div></div><div>Confirmation<div class="num">70</div></div></div><p class="muted">Confidence/agreement are technical scores, not guaranteed win rates. No auto trading.</p></div>
<div class="card"><b>PAIR SCAN RESULTS</b><div id="pairlist" class="list muted">Waiting for data...</div></div><div id="error" class="error"></div></div>
<script>
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
async function refresh(){try{let r=await fetch("/api/state",{cache:"no-store"}),d=await r.json();
for(let [id,v] of [["conn",d.connection],["pairs",d.pairs],["ticks",d.ticks],["candles",d.candles]])document.getElementById(id).textContent=v??0;
document.getElementById("scanstatus").textContent=d.busy?"Scanning...":"Signals: "+(d.signal_count||0);
document.getElementById("error").textContent=d.error||"";
let s=d.signals||[];document.getElementById("signals").innerHTML=s.length?s.slice(0,25).map(x=>`<div class="sig ${x.direction==="UP"?"up":"down"}"><div class="line"><span class="big">${x.direction==="UP"?"▲ UP":"▼ DOWN"}</span><b>${esc(x.asset)}</b></div><div class="line"><span>Confidence ${x.confidence}%</span><span>Agreement ${x.agreement}%</span></div><small>Scan ${x.scan_agreement}% • Confirm ${x.confirm_agreement}% • ${esc(x.reason)}</small></div>`).join(""):'<div class="sig wait"><b>WAIT — NO CONFIRMED SETUP</b><p class="muted">Need enough closed candles and aligned checks.</p></div>';
document.getElementById("pairlist").innerHTML=(d.results||[]).map(x=>`<div class="pair"><span>${esc(x.asset)}</span><span>${x.direction} · ${x.confidence||0}%</span></div>`).join("")||"Waiting for first scan.";
}catch(e){document.getElementById("error").textContent=String(e)}}
async function startScan(){let b=document.getElementById("start");b.disabled=true;b.textContent="SCANNING...";try{await fetch("/api/generate",{method:"POST"});let end=Date.now()+90000;while(Date.now()<end){await refresh();let d=await (await fetch("/api/state",{cache:"no-store"})).json();if(!d.busy&&d.last_scan)break;await new Promise(r=>setTimeout(r,1000));}}finally{b.disabled=false;b.textContent="⭐ START / GENERATE SIGNAL";refresh()}}
refresh();setInterval(refresh,3000);
</script></body></html>"""

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def json(self,obj,status=200):
        b=json.dumps(obj,ensure_ascii=False).encode()
        self.send_response(status);self.send_header("Content-Type","application/json; charset=utf-8")
        self.send_header("Cache-Control","no-store");self.send_header("Content-Length",str(len(b)));self.end_headers();self.wfile.write(b)
    def do_GET(self):
        p=urlparse(self.path).path
        if p=="/":
            b=PAGE.encode();self.send_response(200);self.send_header("Content-Type","text/html; charset=utf-8");self.send_header("Content-Length",str(len(b)));self.end_headers();self.wfile.write(b)
        elif p=="/api/state":self.json(app.state())
        elif p=="/health":self.json({"ok":True})
        elif p=="/api/candles":
            a=parse_qs(urlparse(self.path).query).get("asset",[""])[0]
            self.json({"asset":a,"candles":store.get_candles(a,60,200)})
        else:self.json({"error":"Not found"},404)
    def do_POST(self):
        if urlparse(self.path).path=="/api/generate":
            ok=app.trigger();self.json({"ok":True,"started":ok,"busy":app.busy})
        else:self.json({"error":"Not found"},404)

if __name__=="__main__":
    server=ThreadingHTTPServer(("0.0.0.0",PORT),Handler)
    print("QUOTEX ULTRA AI PRO STARTED:",PORT,flush=True)
    try:server.serve_forever()
    except KeyboardInterrupt:pass
    finally:
        app.running=False
        try:
            if app.feed:app.feed.close()
        except Exception:pass
        store.close();server.server_close()
