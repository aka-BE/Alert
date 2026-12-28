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
RETRY = {"no-answer