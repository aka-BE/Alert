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
LEVELS_FILE = os.getenv("LEVELS_FILE", "/data/levels.json")  # levels edited on the page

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
    "call_results": {},  # alert name -> list of call outcomes (since last restart)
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
overrides = load_json(LEVELS_FILE)  # levels set from the page beat Railway variables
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
ENDED = {"completed", "busy", "no-answer", "failed", "canceled"}
RETRY = {"no-answer", "failed", "canceled"}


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
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>BTC Alerts</title>
<style>
:root{--bg:#f4f5f7;--card:#fff;--text:#14171a;--mute:#6b7280;--ok:#16a34a;--warn:#d97706;--bad:#dc2626;--line:#e5e7eb}
@media (prefers-color-scheme:dark){:root{--bg:#0b0d10;--card:#16191d;--text:#e8eaed;--mute:#8b93a0;--line:#262b31}}
*{box-sizing:border-box}
body{margin:0;padding:16px;background:var(--bg);color:var(--text);font:16px -apple-system,system-ui,sans-serif;max-width:520px;margin:auto}
.banner{padding:10px 14px;border-radius:12px;font-weight:600;margin-bottom:12px;color:#fff}
.banner.ok{background:var(--ok)}.banner.bad{background:var(--bad)}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px 16px;margin-bottom:10px}
.row{display:flex;justify-content:space-between;align-items:baseline;gap:8px}
.name{font-weight:700;font-size:18px}
.lvl{font-size:20px;font-weight:600}
.sub{color:var(--mute);font-size:14px;margin-top:4px}
.pill{display:inline-block;padding:2px 10px;border-radius:999px;font-size:13px;font-weight:600;color:#fff}
.armed{background:var(--ok)}.fired{background:var(--mute)}.wait{background:var(--warn)}
.price{background:var(--text);color:var(--bg);border-radius:14px;padding:12px 16px;margin-bottom:10px;text-align:center}
.price b{font-size:26px}
.price small{display:block;opacity:.7;margin-top:2px}
.foot{color:var(--mute);font-size:13px;margin-top:14px;line-height:1.5}
.err{font-size:14px;margin-top:4px;word-break:break-word;font-weight:400}
.edit{display:flex;gap:8px;margin-top:10px}
.edit input{flex:1;min-width:0;padding:9px 12px;border-radius:10px;border:1px solid var(--line);background:var(--bg);color:var(--text);font-size:16px}
.edit button{padding:9px 16px;border-radius:10px;border:0;background:var(--ok);color:#fff;font-weight:600;font-size:16px}
#msg{margin:0 0 10px 2px}
</style></head><body>
<div id="banner" class="banner ok">Loading...</div>
<div id="msg" class="sub"></div>
<div id="list"></div>
<div class="foot" id="foot"></div>
<script>
const KEY=new URLSearchParams(location.search).get("key");
const fmt=n=>n==null?"-":Number(n).toLocaleString(undefined,{maximumFractionDigits:1});
const when=t=>t?new Date(t*1000).toLocaleString([],{month:"short",day:"numeric",hour:"2-digit",minute:"2-digit",second:"2-digit"}):"-";
function ago(t){let s=Math.max(0,Date.now()/1000-t),d=Math.floor(s/86400);s%=86400;let h=Math.floor(s/3600);s%=3600;let m=Math.floor(s/60);return(d?d+"d ":"")+(h?h+"h ":"")+m+"m"}
async function save(n){
  const v=document.getElementById("in-"+n).value;
  if(v==="")return;
  const msg=document.getElementById("msg");
  try{
    const r=await fetch("/set",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({name:n,level:v,key:KEY})});
    const j=await r.json();
    msg.textContent=r.ok?(n+" set to "+fmt(j.level)+" and re-armed"):("Error: "+(j.error||r.status));
  }catch(e){msg.textContent="Error: cannot reach the service"}
  if(document.activeElement)document.activeElement.blur();
  load();
}
async function load(){
  try{
    const d=await (await fetch("/json")).json();
    const p=d.last_price;
    const problems=[];
    if(d.last_error)problems.push("Price feed: "+d.last_error);
    if(d.last_call_error)problems.push("Last call error: "+d.last_call_error);
    if(d.last_save_error)problems.push("Save error: "+d.last_save_error);
    if(!d.volume_mounted)problems.push("Volume not mounted: state will be lost on restart");
    const b=document.getElementById("banner");
    if(problems.length){b.className="banner bad";b.innerHTML="Problem detected"+problems.map(x=>'<div class="err">'+x+'</div>').join("")}
    else{b.className="banner ok";b.textContent="Everything OK"}

    // don't redraw while you are typing in a box
    if(document.activeElement&&document.activeElement.tagName==="INPUT")return;

    const items=Object.entries(d.alerts).map(([n,a])=>({t:"a",n,a,lvl:a.level}));
    items.push({t:"p",lvl:p==null?0:p});
    items.sort((x,y)=>y.lvl-x.lvl);

    document.getElementById("list").innerHTML=items.map(it=>{
      if(it.t==="p")return '<div class="price"><b>'+fmt(p)+'</b><small>'+d.symbol+' live price</small></div>';
      const a=it.a;
      let pill,line;
      if(!a.armed){pill='<span class="pill fired">Fired</span>';line="at "+fmt(a.fired_price)+", "+when(a.fired_at)}
      else if(!a.primed){pill='<span class="pill wait">Waiting</span>';line="price is past the level, waiting for it to come back and cross"}
      else{
        pill='<span class="pill armed">Armed</span>';
        const dist=a.direction==="above"?a.level-p:p-a.level;
        const pct=p?(dist/p*100):0;
        line=fmt(Math.abs(dist))+" ("+Math.abs(pct).toFixed(2)+"%) away";
      }
      const arrow=a.direction==="above"?"&#9650; crosses above":"&#9660; crosses below";
      const res=(d.call_results[it.n]||[]);
      const edit='<div class="edit"><input id="in-'+it.n+'" type="number" inputmode="decimal" step="any" placeholder="New level"><button data-n="'+it.n+'" onclick="save(this.dataset.n)">Save</button></div>';
      return '<div class="card"><div class="row"><span class="name">'+it.n+'</span><span class="lvl">'+fmt(a.level)+'</span></div>'
        +'<div class="row" style="margin-top:6px"><span class="sub">'+arrow+'</span>'+pill+'</div>'
        +'<div class="sub">'+line+'</div>'
        +(res.length?'<div class="sub">Calls: '+res.join(", ")+'</div>':'')
        +edit+'</div>';
    }).join("");

    document.getElementById("foot").innerHTML="Running for "+ago(d.started_at)+" (started "+when(d.started_at)+")<br>Updates every 2 seconds";
  }catch(e){
    const b=document.getElementById("banner");b.className="banner bad";b.textContent="Cannot reach the service";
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