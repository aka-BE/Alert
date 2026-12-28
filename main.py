import asyncio
import json
import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from twilio.rest import Client

ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID")
AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN")
FROM_NUMBER = os.getenv("TWILIO_FROM_NUMBER")
TO_NUMBER = os.getenv("MY_PHONE_NUMBER")
SECRET = os.getenv("SECRET")  # optional, protects /test and /rearm

BASE_URL = "https://alert-production-f2becb6a.up.railway.app"

SYMBOL = "BTCUSDT"
POLL = float(os.getenv("POLL_SECONDS", "2"))
PRICE_URL = "https://fapi.binance.com/fapi/v1/ticker/price"

# Saved on the Railway Volume (mount path /data) so restarts don't lose state
STATE_FILE = os.getenv("STATE_FILE", "/data/state.json")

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
}


def load_saved() -> dict:
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


# armed  = alert is waiting to fire
# primed = the price has been seen on the "near" side of the level since the
#          alert was set or re-armed, so a move past the level is a real cross
saved = load_saved()
alerts = {}
for name, (level, direction) in ALERT_DEFS.items():
    if not level:
        continue
    lvl = float(level)
    s = saved.get(name)
    if s and s.get("level") == lvl and s.get("direction") == direction:
        # Same level as before the restart: keep its state
        alerts[name] = {
            "level": lvl,
            "direction": direction,
            "armed": bool(s.get("armed", True)),
            "primed": bool(s.get("primed", False)),
            "fired_at": s.get("fired_at"),
            "fired_price": s.get("fired_price"),
        }
    else:
        # New or changed level: start fresh
        alerts[name] = {
            "level": lvl,
            "direction": direction,
            "armed": True,
            "primed": False,
            "fired_at": None,
            "fired_price": None,
        }


def save_state():
    try:
        os.makedirs(os.path.dirname(STATE_FILE) or ".", exist_ok=True)
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(alerts, f)
        os.replace(tmp, STATE_FILE)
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
            to=TO_NUMBER, from_=FROM_NUMBER, url=f"{BASE_URL}/twiml?name={name}"
        )
    )


async def fire(name: str):
    # The lock makes simultaneous alerts call one after another, not at once
    async with call_lock:
        try:
            call = await place_call(name)
            status["last_call_error"] = None
            print(f"✅ {name}: call started {call.sid}")
        except Exception as e:
            status["last_call_error"] = str(e)
            print(f"❌ {name}: error making call: {e}")
        await asyncio.sleep(40)  # let this call finish before the next one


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
                        # not primed: price was already past the level when it
                        # was set, so wait for it to come back and cross again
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


@app.get("/")
async def health():
    return {"status": "ok", "symbol": SYMBOL, **status, "alerts": alerts}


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