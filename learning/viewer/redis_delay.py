"""Control the downstream latency on the scoring replicas' Redis connection."""
import json
from threading import Lock
from urllib.error import URLError
from urllib.request import Request, urlopen

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

router = APIRouter(prefix="/redis/delay")
toxics = "http://toxiproxy:8474/proxies/scoring-redis/toxics"
name = "viewer-latency"
lock = Lock()


def call(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=2) as response:
            payload = response.read()
            return json.loads(payload) if payload else None
    except (URLError, OSError) as error:
        raise HTTPException(503, "Не удалось связаться с Toxiproxy") from error


@router.get("")
def status():
    return {"enabled": any(toxic["name"] == name for toxic in call("GET", toxics))}


def set_delay(enabled):
    with lock:
        if status()["enabled"] != enabled:
            if enabled:
                call("POST", toxics, {"name": name, "type": "latency", "stream": "downstream",
                                      "attributes": {"latency": 150, "jitter": 0}})
            else:
                call("DELETE", f"{toxics}/{name}")
        return {"enabled": enabled}


class Delay(BaseModel):
    enabled: bool


@router.put("")
def change(setting: Delay):
    return set_delay(setting.enabled)
