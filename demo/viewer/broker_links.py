"""Each broker client uses a dedicated Toxiproxy listener."""
from threading import Lock
from typing import Literal

from fastapi import APIRouter
from pydantic import BaseModel

from redis_delay import call

router = APIRouter(prefix="/broker-links")
links = ("worker-a", "worker-b", "relay")
endpoint = "http://toxiproxy:8474/proxies"


def switch(link, enabled):
    return call("POST", f"{endpoint}/{link}", {"enabled": enabled})["enabled"]


def restore_links():
    for link in links:
        switch(link, True)


delay_lock = Lock()
delay_name = "viewer-scoring-latency"


def scoring_delay(enabled):
    url = f"{endpoint}/worker-scoring/toxics"
    with delay_lock:
        active = any(t["name"] == delay_name for t in call("GET", url))
        if enabled and not active:
            call("POST", url, {"name": delay_name, "type": "latency", "stream": "downstream",
                               "attributes": {"latency": 4000, "jitter": 0}})
        elif active and not enabled:
            call("DELETE", f"{url}/{delay_name}")


@router.get("")
def status():
    proxies = call("GET", endpoint)
    return {**{link: proxies[link]["enabled"] for link in links},
            "scoring-delay": any(t["name"] == delay_name for t in proxies["worker-scoring"]["toxics"])}


class Setting(BaseModel):
    enabled: bool


@router.put("/{link}")
def update(link: Literal["worker-a", "worker-b", "relay", "scoring-delay"], setting: Setting):
    if link == "scoring-delay":
        scoring_delay(setting.enabled)
        return {"enabled": setting.enabled}
    return {"enabled": switch(link, setting.enabled)}
