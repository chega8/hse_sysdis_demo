"""Each broker client uses a dedicated Toxiproxy listener."""
from base64 import b64encode
import json
import os
import pika
from threading import Lock
from typing import Literal
from urllib.error import URLError
from urllib.request import Request, urlopen

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel


def call(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=2) as response:
            payload = response.read()
            return json.loads(payload) if payload else None
    except (URLError, OSError) as error:
        raise HTTPException(503, "Не удалось связаться с Toxiproxy") from error

router = APIRouter(prefix="/broker-links")
links = ("worker-a", "worker-b", "relay")
endpoint = "http://toxiproxy:8474/proxies"


def broker_api(path):
    credentials = pika.URLParameters(os.getenv(
        "AMQP_URL", "amqp://orders:local-demo@rabbitmq:5672/%2F"
    )).credentials
    token = b64encode(f"{credentials.username}:{credentials.password}".encode()).decode()
    request = Request("http://rabbitmq:15672/api/" + path, headers={"Authorization": "Basic " + token})
    with urlopen(request, timeout=3) as response:
        return json.load(response)


def switch(link, enabled):
    return call("POST", f"{endpoint}/{link}", {"enabled": enabled})["enabled"]


def restore_links():
    for link in links:
        switch(link, True)


delay_lock = Lock()
delays = {
    "scoring-delay": ("worker-scoring", "viewer-scoring-latency", 4000),
    "cache-delay": ("olist-cache", "viewer-cache-latency", 150),
}


def set_delay(link, enabled):
    proxy, delay_name, milliseconds = delays[link]
    url = f"{endpoint}/{proxy}/toxics"
    with delay_lock:
        active = any(t["name"] == delay_name for t in call("GET", url))
        if enabled and not active:
            call("POST", url, {"name": delay_name, "type": "latency", "stream": "downstream",
                               "attributes": {"latency": milliseconds, "jitter": 0}})
        elif active and not enabled:
            call("DELETE", f"{url}/{delay_name}")


@router.get("")
def status():
    proxies = call("GET", endpoint)
    return {**{link: proxies[link]["enabled"] for link in links},
            **{link: any(t["name"] == name for t in proxies[proxy]["toxics"])
               for link, (proxy, name, _) in delays.items()}}


class Setting(BaseModel):
    enabled: bool


@router.put("/{link}")
def update(link: Literal["worker-a", "worker-b", "relay", "scoring-delay", "cache-delay"], setting: Setting):
    if link in delays:
        set_delay(link, setting.enabled)
        return {"enabled": setting.enabled}
    return {"enabled": switch(link, setting.enabled)}
