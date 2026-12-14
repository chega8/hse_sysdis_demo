"""Generate orders against the classroom API. One run is shared by all viewer tabs."""
import asyncio
import json
import logging
import math
import os
import random
from concurrent.futures import ThreadPoolExecutor
from typing import Literal
from dataclasses import asdict, dataclass
from http.client import HTTPException
from time import monotonic
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import broker_links
from traffic_metrics import Phase, backlog
from order_examples import delivery_example
from fastapi import APIRouter, HTTPException as ApiError
from pydantic import BaseModel, Field


class Settings(BaseModel):
    rps: int = Field(ge=1, le=1000)
    seconds: int = Field(ge=1, le=3600)
    users: int = Field(default=2, ge=2, le=10000)
    concurrency: int = Field(default=16, ge=1, le=128)
    fault: Literal["none", "worker-a", "worker-b", "relay", "scoring-delay", "cache-delay"] = "none"


@dataclass
class Progress:
    phase: str = "idle"
    sent: int = 0
    accepted: int = 0
    failed: int = 0
    skipped: int = 0


def send_order(user_id):
    payload = {"delivery": delivery_example()}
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


def set_fault(fault, active):
    if fault in broker_links.delays:
        broker_links.set_delay(fault, active)
    else:
        broker_links.switch(fault, not active)


class Traffic:
    def __init__(self):
        self.progress = Progress()
        self.settings = None
        self.task = None
        self.lock = asyncio.Lock()
        self.phases = []

    def status(self):
        return {**asdict(self.progress), "settings": self.settings,
                "windows": [phase.summary() for phase in self.phases]}

    async def start(self, settings):
        if self.task and not self.task.done():
            raise ApiError(409, "Прогон уже идёт")
        if settings.fault != "none":
            links = await asyncio.to_thread(broker_links.status)
            if links[settings.fault] != (settings.fault not in broker_links.delays):
                raise ApiError(409, "Сбой уже включён вручную. Восстановите связь или снимите задержку до прогона.")
        self.phases = [Phase("baseline")]
        logging.getLogger("uvicorn.error").info("Traffic started: %s", settings.model_dump())

        self.settings = settings
        self.progress = Progress("running")
        self.cancel = asyncio.Event()
        self.task = asyncio.create_task(self.run(settings))

    async def wait_until(self, deadline):
        try:
            await asyncio.wait_for(self.cancel.wait(), max(0, deadline - monotonic()))
        except TimeoutError:
            pass
        return self.cancel.is_set()

    async def fault_window(self, settings, started):
        if await self.wait_until(started + settings.seconds * .25):
            return
        try:
            await asyncio.to_thread(set_fault, settings.fault, True)
            self.phases.append(Phase("fault"))
            await self.wait_until(started + settings.seconds * .75)
        except Exception:
            self.progress.phase = "fault_failed"
            self.cancel.set()
            logging.exception("Could not apply traffic fault %s", settings.fault)
        finally:
            try:
                await asyncio.to_thread(set_fault, settings.fault, False)
                if not self.cancel.is_set():
                    self.phases.append(Phase("recovery"))
            except Exception:
                self.progress.phase = "restore_failed"
                self.cancel.set()
                logging.exception("Could not restore traffic fault %s", settings.fault)

    async def sample_backlog(self):
        while not self.cancel.is_set():
            phase = self.phases[-1]
            try:
                sample = await asyncio.to_thread(backlog)
                if phase is self.phases[-1]:
                    phase.sample(sample)
            except Exception:
                logging.warning("Could not sample traffic backlog", exc_info=True)
            await self.wait_until(monotonic() + 2)

    async def send(self, settings, pool, phase):
        started = monotonic()
        user = f"olist-load-{random.randrange(settings.users)}"
        if await asyncio.get_running_loop().run_in_executor(pool, send_order, user):
            phase.latency_ms[math.ceil(1000 * (monotonic() - started))] += 1
            self.progress.accepted += 1
        else:
            self.progress.failed += 1

    async def run(self, settings):
        started = monotonic()
        pool = ThreadPoolExecutor(max_workers=settings.concurrency)
        pending = set()
        sampler = asyncio.create_task(self.sample_backlog())
        window = asyncio.create_task(self.fault_window(settings, started)) if settings.fault != "none" else None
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
                if len(pending) < settings.concurrency:
                    self.progress.sent += 1
                    pending.add(asyncio.create_task(self.send(settings, pool, self.phases[-1])))
                else:
                    self.progress.skipped += 1
                slot += 1
            await self.wait_until(started + settings.seconds)
        finally:
            stopped = self.cancel.is_set()
            self.cancel.set()
            try:
                if window:
                    await window
                await sampler
                await asyncio.gather(*pending)
            finally:
                pool.shutdown(wait=True)
                if self.progress.phase not in ("fault_failed", "restore_failed"):
                    self.progress.phase = "stopped" if stopped else "done"
                logging.getLogger("uvicorn.error").info("Traffic %s: %s, phases: %s", self.settings,
                                                        self.progress, self.status()["windows"])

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


@router.on_event("shutdown")
async def stop_active_run():
    await traffic.stop()
