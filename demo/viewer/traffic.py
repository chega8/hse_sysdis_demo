"""Generate orders against the classroom API. One run is shared by all viewer tabs."""
import asyncio
import json
import os
import random
from dataclasses import asdict, dataclass
from http.client import HTTPException
from time import monotonic
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg
from database import seed_traffic_profiles
from fastapi import APIRouter, HTTPException as ApiError
from pydantic import BaseModel, Field


class Settings(BaseModel):
    rps: int = Field(ge=1, le=20)
    seconds: int = Field(ge=1, le=300)
    users: int = Field(default=2, ge=2, le=1000)
    unpaid_percent: int = Field(ge=0, le=100)


@dataclass
class Progress:
    phase: str = "idle"
    sent: int = 0
    accepted: int = 0
    failed: int = 0
    skipped: int = 0


def prepare_users(count):
    paid = ["demo-paid"]
    unpaid = ["demo-unpaid"]
    for index in range(2, count):
        group = paid if index % 2 == 0 else unpaid
        group.append(f"traffic-profile-{index}")
    if count > 2:
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            seed_traffic_profiles(db, paid, unpaid)
    return paid, unpaid


def send_order(user_id):
    payload = {"item": random.choice(("книга", "тетрадь", "карандаш")), "quantity": random.randint(1, 5)}
    request = Request("http://api:8000/orders", data=json.dumps({"user_id": user_id, "payload": payload}).encode(),
                      headers={"Content-Type": "application/json", "Idempotency-Key": str(uuid4())})
    try:
        with urlopen(request, timeout=5) as response:
            return response.status == 202
    except HTTPError as error:
        error.close()
        return False
    except (OSError, HTTPException):
        return False


class Traffic:
    def __init__(self):
        self.progress = Progress()
        self.settings = None
        self.task = None
        self.lock = asyncio.Lock()

    def status(self):
        return {**asdict(self.progress), "settings": self.settings}

    async def start(self, settings):
        if self.task and not self.task.done():
            raise ApiError(409, "Прогон уже идёт")
        self.paid, self.unpaid = await asyncio.to_thread(prepare_users, settings.users)
        self.settings = settings
        self.progress = Progress("running")
        self.cancel = asyncio.Event()
        self.task = asyncio.create_task(self.run(settings))

    async def send(self, settings):
        group = self.unpaid if random.randrange(100) < settings.unpaid_percent else self.paid
        if await asyncio.to_thread(send_order, random.choice(group)):
            self.progress.accepted += 1
        else:
            self.progress.failed += 1

    async def run(self, settings):
        started = monotonic()
        pending = set()
        slot = 0
        total = settings.rps * settings.seconds
        try:
            while slot < total and not self.cancel.is_set():
                deadline = started + slot / settings.rps
                delay = deadline - monotonic()
                if delay > 0:
                    try:
                        await asyncio.wait_for(self.cancel.wait(), delay)
                        break
                    except TimeoutError:
                        pass
                # Skip missed slots instead of sending a burst after a stall.
                current = min(total, int((monotonic() - started) * settings.rps))
                self.progress.skipped += max(0, current - slot)
                slot = max(current, slot)
                if slot >= total:
                    break
                pending = {task for task in pending if not task.done()}
                if len(pending) < 16:
                    self.progress.sent += 1
                    pending.add(asyncio.create_task(self.send(settings)))
                else:
                    self.progress.skipped += 1
                slot += 1
        finally:
            await asyncio.gather(*pending)
            self.progress.phase = "stopped" if self.cancel.is_set() else "done"

    async def stop(self):
        if self.task and not self.task.done():
            self.progress.phase = "stopping"
            self.cancel.set()
            await self.task


traffic = Traffic()
router = APIRouter(prefix="/traffic")


@router.get("")
async def status():
    return traffic.status()


@router.post("")
async def start(settings: Settings):
    async with traffic.lock:
        await traffic.start(settings)
    return traffic.status()


@router.post("/stop")
async def stop():
    async with traffic.lock:
        await traffic.stop()
    return traffic.status()
