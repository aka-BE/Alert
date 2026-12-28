import asyncio
import json
import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from twilio.rest import Client

ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID")
AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN")
FROM_NUMBER = os.getenv("TWILIO_FROM_NUMBER")
TO_NUMBER = os.getenv("MY_PHONE_NUMBER")
SECRET = os.getenv("SECRET")  # optional: if set, /test, /rearm and editing need ?key=

BASE_URL = "https://alert-production-f2becb6a.up.railway.app"

SYMBOL = "BTCUSDT"
POLL = float(os.getenv("POLL_SECONDS", "2"))
PRICE_URL = "https://fapi.binance.com/fapi/v1/ticker/price"

# Retry settings: call again if the call ends as no-answer or failed
ATTEMPTS = int(os.getenv("CALL_ATTEMPTS", "5"))
RING = int(os.getenv("RING_SECONDS", "40"))  # how long each call rings
RETRY_GAP = int(os.getenv("RETRY_GAP", "5"))  # pause before the next attempt

# Saved on the Railway Volume (mount path /data) so restarts don't lose state
STATE_FILE = os.getenv("STATE_FILE", "/data/state.json")
LEVELS_FILE = os.getenv("LEVELS_FILE", "/data/levels.json")

# name -> (level from Railway variable, direction)
ALERT_DEFS = {
    "A1": (os.getenv("A1"), "above"),
    "A2": (os.getenv("A2"), "above"),
    "B1": (os.getenv("B1"), "below"),
    "B2": (os.getenv("B2"), "below"),
}

status = {
    "last_price": None,
    "last_error": None,
    "last_call_error": None,
    "last_save_error": None,
    "started_at": time.time(),
    "volume_mounted": os.path.ismount(os.path.dirname(STATE_FILE) or "/"),
    "call_results": {},
}


def load_json(path: str) -> dict:
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return {}


def fresh(level: float, direction: str) -> dict:
    return {
        "level": level,
        "direction": direction,
        "armed": True,
        "primed": False,
        "fired_at": None,
        "fired_price": None,
    }


# armed  = alert is waiting to fire
# primed = the price has been seen on the "near" side of the level since the
#          alert was set or re-armed, so a move past the level is a real cross
saved = load_json(STATE_FILE)
overrides = load_json(LEVELS_FILE)
alerts = {}
for name, (env_level, direction) in ALERT_DEFS.items():
    level = overrides.get(name, env_level)
    if level in (None, ""):
        continue
    lvl = float(level)
    s = saved.get(name)
    if s and s.get("level") == lvl and s.get("direction") == direction:
        alerts[name] = {
            "level": lvl,
            "direction": direction,
            "armed": bool(s.get("armed", True)),
            "primed": bool(s.get("primed", False)),
            "fired_at": s.get("fired_at"),
            "fired_price": s.get("fired_price"),
        }
    else:
        alerts[name] = fresh(lvl, direction)


def write_json(path: str, data: dict):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def save_state():
    try:
        write_json(STATE_FILE, alerts)
        write_json(LEVELS_FILE, overrides)
        status["last_save_error"] = None
    except Exception as e:
        status["last_save_error"] = str(e)
        print(f"State save error: {e}")


client = Client(ACCOUNT_SID, AUTH_TOKEN)
call_lock = asyncio.Lock()


def authorized(request: Request) -> bool:
    return not SECRET or request.query_params.get("key") == SECRET


async def place_call(name: str):
    return await asyncio.to_thread(
        lambda: client.calls.create(
            to=TO_NUMBER,
            from_=FROM_NUMBER,
            url=f"{BASE_URL}/twiml?name={name}",
            timeout=RING,
        )
    )


# Final call states from Twilio. "in-progress" means you picked up.
ENDED = {
    "completed",
    "busy",
    "no-answer",
    "failed",
    "canceled",
}
RETRY = {
    "no-answer",
    "failed",
    "canceled",
}


async def wait_for_result(sid: str) -> str:
    deadline = time.time() + RING + 30
    st = "queued"
    while time.time() < deadline:
        await asyncio.sleep(2)
        try:
            call = await asyncio.to_thread(lambda: client.calls(sid).fetch())
            st = call.status
        except Exception as e:
            print(f"Status check failed: {e}")
            continue
        if st in ENDED or st == "in-progress":
            return st
    return st


async def fire(name: str):
    results = status["call_results"].setdefault(name, [])
    # The lock makes simultaneous alerts call one after another, not at once
    async with call_lock:
        for attempt in range(1, ATTEMPTS + 1):
            try:
                call = await place_call(name)
                status["last_call_error"] = None
                print(f"✅ {name}: call {attempt}/{ATTEMPTS} started {call.sid}")
            except Exception as e:
                status["last_call_error"] = str(e)
                print(f"❌ {name}: error making call: {e}")
                results.append("error")
                if attempt < ATTEMPTS:
                    await asyncio.sleep(RETRY_GAP)
                continue

            result = await wait_for_result(call.sid)
            results.append(result)
            print(f"📞 {name}: attempt {attempt} ended as {result}")

            if result not in RETRY:
                # completed, busy (declined) or answered: you got it, stop
                return
            if attempt < ATTEMPTS:
                await asyncio.sleep(RETRY_GAP)
        print(f"⚠️ {name}: no answer after {ATTEMPTS} attempts, giving up")


async def watcher():
    first = True
    async with httpx.AsyncClient(timeout=10) as http:
        while True:
            try:
                r = await http.get(PRICE_URL, params={"symbol": SYMBOL})
                r.raise_for_status()
                price = float(r.json()["price"])
                status["last_price"] = price
                status["last_error"] = None

                changed = False
                for name, a in alerts.items():
                    if not a["armed"]:
                        continue
                    if a["direction"] == "above":
                        beyond = price >= a["level"]
                    else:
                        beyond = price <= a["level"]

                    if beyond:
                        if a["primed"]:
                            tag = " (catch-up after restart)" if first else ""
                            print(f"🚨 {name}: {SYMBOL} {a['direction']} {a['level']} at {price}{tag}")
                            a["armed"] = False
                            a["fired_at"] = time.time()
                            a["fired_price"] = price
                            changed = True
                            asyncio.create_task(fire(name))
                    elif not a["primed"]:
                        a["primed"] = True
                        changed = True

                if changed:
                    save_state()  # saved before the call, so it can't repeat
                first = False
            except Exception as e:
                status["last_error"] = str(e)
                print(f"Price fetch error: {e}")
            await asyncio.sleep(POLL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    save_state()
    task = asyncio.create_task(watcher())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/json")
async def status_json():
    return {"status": "ok", "symbol": SYMBOL, **status, "alerts": alerts}


@app.post("/set")
async def set_level(request: Request):
    # Change one alert's level from the page. Needs the key only if SECRET is set.
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "bad request"}, status_code=400)
    if SECRET and body.get("key") != SECRET:
        return JSONResponse({"error": "Forbidden"}, status_code=403)
    name = body.get("name")
    if name not in ALERT_DEFS:
        return JSONResponse({"error": "unknown alert"}, status_code=400)
    try:
        lvl = float(body.get("level"))
        if lvl <= 0:
            raise ValueError
    except Exception:
        return JSONResponse({"error": "level must be a positive number"}, status_code=400)
    alerts[name] = fresh(lvl, ALERT_DEFS[name][1])
    overrides[name] = lvl
    status["call_results"].pop(name, None)
    save_state()
    return {"ok": True, "name": name, "level": lvl}


PAGE = """<!doctype html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#07090d">
<title>BTC Alerts</title>
<style>
:root{--bg:#07090d;--panel:#10141b;--panel2:#161b25;--text:#eef1f6;--mute:#7d8796;--line:#1f2632;--up:#22c55e;--down:#ef4444;--warn:#f59e0b;--accent:#6366f1}
@media (prefers-color-scheme:light){:root{--bg:#eef1f6;--panel:#ffffff;--panel2:#f6f8fb;--text:#10141b;--mute:#667085;--line:#e3e8ef}}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
body{margin:0;padding:calc(16px + env(safe-area-inset-top)) 16px calc(40px + env(safe-area-inset-bottom));background:var(--bg);color:var(--text);font:16px -apple-system,system-ui,sans-serif;max-width:520px;margin:auto}
.hero{position:relative;overflow:hidden;border-radius:24px;padding:22px 18px 18px;background:linear-gradient(150deg,var(--panel2),var(--panel));border:1px solid var(--line);text-align:center;margin-bottom:14px}
.hero:before{content:"";position:absolute;left:50%;top:-90px;width:320px;height:200px;transform:translateX(-50%);background:radial-gradient(closest-side,rgba(99,102,241,.28),transparent);pointer-events:none}
.chip{display:inline-flex;align-items:center;gap:7px;font-size:13px;font-weight:600;color:var(--mute);padding:5px 12px;border-radius:999px;background:var(--bg);border:1px solid var(--line)}
.dot{width:8px;height:8px;border-radius:50%;background:var(--up);box-shadow:0 0 0 0 rgba(34,197,94,.6);animation:pulse 2s infinite}
.dot.bad{background:var(--down);animation:none}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(34,197,94,.55)}70%{box-shadow:0 0 0 9px rgba(34,197,94,0)}100%{box-shadow:0 0 0 0 rgba(34,197,94,0)}}
.big{position:relative;font-size:46px;font-weight:800;letter-spacing:-1.5px;margin:12px 0 2px;font-variant-numeric:tabular-nums;transition:color .3s}
.big.up{color:var(--up)}.big.down{color:var(--down)}
.sym{color:var(--mute);font-size:13px;letter-spacing:1px;font-weight:600}
.next{position:relative;margin-top:12px;font-size:14px;color:var(--mute)}
.next b{color:var(--text)}
#problems{margin-bottom:12px}
.prob{background:rgba(239,68,68,.12);border:1px solid rgba(239,68,68,.4);color:var(--down);border-radius:14px;padding:10px 14px;font-size:14px;margin-bottom:8px;word-break:break-word}
.marker{display:flex;align-items:center;gap:10px;margin:2px 0 12px;color:var(--mute);font-size:13px;font-weight:700}
.marker:before,.marker:after{content:"";flex:1;height:1px;background:linear-gradient(90deg,transparent,var(--accent),transparent)}
.marker span{background:var(--accent);color:#fff;border-radius:999px;padding:3px 12px;font-variant-numeric:tabular-nums}
.alert{position:relative;overflow:hidden;background:var(--panel);border:1px solid var(--line);border-radius:20px;padding:14px 16px 14px 22px;margin-bottom:10px}
.alert:before{content:"";position:absolute;left:0;top:0;bottom:0;width:6px;background:var(--c)}
.alert.above{--c:var(--up)}.alert.below{--c:var(--down)}
.alert.fired{opacity:.62}
.top{display:flex;justify-content:space-between;align-items:center;gap:10px}
.name{font-weight:800;font-size:19px;display:flex;align-items:center;gap:8px}
.dir{font-size:12px;font-weight:700;color:var(--c);background:var(--panel2);border:1px solid var(--line);border-radius:999px;padding:2px 9px}
.lvl{font-size:22px;font-weight:700;font-variant-numeric:tabular-nums}
.mid{display:flex;justify-content:space-between;align-items:center;margin-top:8px;gap:8px}
.line{color:var(--mute);font-size:14px}
.pill{font-size:12px;font-weight:700;padding:3px 11px;border-radius:999px;color:#fff;white-space:nowrap}
.p-armed{background:var(--up)}.p-fired{background:var(--mute)}.p-wait{background:var(--warn)}
.bar{height:6px;border-radius:99px;background:var(--panel2);margin-top:10px;overflow:hidden}
.bar i{display:block;height:100%;border-radius:99px;background:var(--c);transition:width .6s}
.calls{margin-top:8px;display:flex;gap:6px;flex-wrap:wrap}
.calls em{font-style:normal;font-size:12px;color:var(--mute);background:var(--panel2);border:1px solid var(--line);border-radius:8px;padding:2px 8px}
.pen{margin-top:10px;background:none;border:0;color:var(--accent);font-size:14px;font-weight:600;padding:4px 0}
.edit{display:flex;gap:8px;margin-top:8px}
.edit input{flex:1;min-width:0;padding:11px 13px;border-radius:12px;border:1px solid var(--line);background:var(--bg);color:var(--text);font-size:16px}
.edit button{padding:11px 18px;border-radius:12px;border:0;background:var(--accent);color:#fff;font-weight:700;font-size:16px}
.foot{color:var(--mute);font-size:13px;text-align:center;margin-top:18px;line-height:1.6}
#toast{position:fixed;left:14px;right:14px;bottom:calc(16px + env(safe-area-inset-bottom));z-index:10;background:var(--text);color:var(--bg);padding:13px 16px;border-radius:14px;font-weight:700;display:none;text-align:center}
</style></head><body>
<div class="hero">
  <span class="chip"><span id="dot" class="dot"></span><span id="state">Connecting</span></span>
  <div id="price" class="big">-</div>
  <div class="sym" id="sym">BTCUSDT</div>
  <div class="next" id="next"></div>
</div>
<div id="problems"></div>
<div id="list"></div>
<div class="foot" id="foot"></div>
<div id="toast"></div>
<script>
const KEY=new URLSearchParams(location.search).get("key");
const fmt=n=>n==null?"-":Number(n).toLocaleString(undefined,{maximumFractionDigits:1});
const when=t=>t?new Date(t*1000).toLocaleString([],{month:"short",day:"numeric",hour:"2-digit",minute:"2-digit"}):"-";
function ago(t){let s=Math.max(0,Date.now()/1000-t),d=Math.floor(s/86400);s%=86400;let h=Math.floor(s/3600);s%=3600;let m=Math.floor(s/60);return(d?d+"d ":"")+(h?h+"h ":"")+m+"m"}
let last=null,prev=null,open={},draft={};
function toast(t){const e=document.getElementById("toast");e.textContent=t;e.style.display="block";clearTimeout(window._tt);window._tt=setTimeout(()=>{e.style.display="none"},5000)}
async function save(n){
  const v=document.getElementById("in-"+n).value;
  if(v===""){toast("Type a level first");return}
  toast("Saving...");
  try{
    const r=await fetch("/set",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({name:n,level:v,key:KEY})});
    const j=await r.json();
    if(r.ok){toast(n+" set to "+fmt(j.level)+" and re-armed");open[n]=false;delete draft[n]}
    else toast("Error: "+(j.error||r.status));
  }catch(e){toast("Error: cannot reach the service")}
  if(document.activeElement)document.activeElement.blur();
  load();
}
function toggle(n){open[n]=!open[n];if(last)render(last,true)}
function render(d,force){
  const p=d.last_price;
  const pe=document.getElementById("price");
  pe.textContent=fmt(p);
  if(prev!=null&&p!=null&&p!==prev){pe.className="big "+(p>prev?"up":"down");setTimeout(()=>{pe.className="big"},700)}
  prev=p;
  document.getElementById("sym").textContent=d.symbol;
  const problems=[];
  if(d.last_error)problems.push("Price feed: "+d.last_error);
  if(d.last_call_error)problems.push("Last call error: "+d.last_call_error);
  if(d.last_save_error)problems.push("Save error: "+d.last_save_error);
  if(!d.volume_mounted)problems.push("Volume not mounted: state will be lost on restart");
  document.getElementById("dot").className="dot"+(problems.length?" bad":"");
  document.getElementById("state").textContent=problems.length?"Problem":"Live";
  document.getElementById("problems").innerHTML=problems.map(x=>'<div class="prob">'+x+'</div>').join("");

  let near=null;
  Object.entries(d.alerts).forEach(([n,a])=>{
    if(!a.armed||!a.primed||p==null)return;
    const dist=Math.abs(a.level-p);
    if(!near||dist<near.dist)near={n,dist,a};
  });
  document.getElementById("next").innerHTML=near?('Next: <b>'+near.n+'</b> at '+fmt(near.a.level)+' &middot; '+fmt(near.dist)+' away ('+(near.dist/p*100).toFixed(2)+'%)'):'No alerts armed';

  document.getElementById("foot").innerHTML="Running for "+ago(d.started_at)+" &middot; started "+when(d.started_at)+"<br>Updates every 2 seconds";

  if(!force&&document.activeElement&&document.activeElement.tagName==="INPUT")return;

  const items=Object.entries(d.alerts).map(([n,a])=>({t:"a",n,a,lvl:a.level}));
  items.push({t:"p",lvl:p==null?0:p});
  items.sort((x,y)=>y.lvl-x.lvl);

  document.getElementById("list").innerHTML=items.map(it=>{
    if(it.t==="p")return '<div class="marker"><span>'+fmt(p)+'</span></div>';
    const a=it.a,n=it.n;
    let pill,line,bar="";
    if(!a.armed){
      pill='<span class="pill p-fired">Fired</span>';
      line="at "+fmt(a.fired_price)+" &middot; "+when(a.fired_at);
    }else if(!a.primed){
      pill='<span class="pill p-wait">Waiting</span>';
      line="price is past the level, waits for a fresh cross";
    }else{
      pill='<span class="pill p-armed">Armed</span>';
      const dist=Math.abs(a.level-p),pct=p?dist/p*100:0;
      line=fmt(dist)+" away &middot; "+pct.toFixed(2)+"%";
      const fill=Math.max(3,Math.min(100,100-pct/5*100));
      bar='<div class="bar"><i style="width:'+fill+'%"></i></div>';
    }
    const dir=a.direction==="above"?"&#9650; above":"&#9660; below";
    const res=(d.call_results[n]||[]).map(x=>'<em>'+x+'</em>').join("");
    const isOpen=!!open[n];
    const val=draft[n]!=null?draft[n]:"";
    const edit=isOpen
      ?'<div class="edit"><input id="in-'+n+'" type="number" inputmode="decimal" step="any" placeholder="New level" value="'+val+'" oninput="draft[\\''+n+'\\']=this.value"><button onclick="save(\\''+n+'\\')">Save</button></div>'
      :'';
    return '<div class="alert '+a.direction+(a.armed?'':' fired')+'">'
      +'<div class="top"><span class="name">'+n+'<span class="dir">'+dir+'</span></span><span class="lvl">'+fmt(a.level)+'</span></div>'
      +'<div class="mid"><span class="line">'+line+'</span>'+pill+'</div>'
      +bar
      +(res?'<div class="calls">'+res+'</div>':'')
      +'<button class="pen" onclick="toggle(\\''+n+'\\')">'+(isOpen?'Cancel':'Edit level')+'</button>'
      +edit+'</div>';
  }).join("");
}
async function load(){
  try{
    const d=await (await fetch("/json")).json();
    last=d;render(d,false);
  }catch(e){
    document.getElementById("dot").className="dot bad";
    document.getElementById("state").textContent="Cannot reach service";
  }
}
load();setInterval(load,2000);
</script></body></html>"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return PAGE


@app.api_route("/twiml", methods=["GET", "POST"])
async def twiml(request: Request):
    name = request.query_params.get("name", "alert")
    xml = (
        f'<Response><Say>Alert {name} triggered.</Say>'
        f'<Pause length="5"/></Response>'
    )
    return Response(content=xml, media_type="application/xml")


@app.get("/test")
async def test(request: Request):
    # One single call, no retries
    if not authorized(request):
        return Response("Forbidden", status_code=403)
    call = await place_call("test")
    return {"call": call.sid}


@app.get("/rearm")
async def rearm(request: Request):
    # /rearm re-arms all alerts, /rearm?name=A1 re-arms just one
    if not authorized(request):
        return Response("Forbidden", status_code=403)
    name = request.query_params.get("name")
    targets = [name] if name else list(alerts)
    for n in targets:
        if n in alerts:
            alerts[n]["armed"] = True
            alerts[n]["primed"] = False  # waits for a fresh cross
    save_state()
    return {"rearmed": targets}