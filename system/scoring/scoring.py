import asyncio
import logging
import os
from contextlib import suppress
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from score_engine.cache import LocalFeatures, RedisFeatures
from score_engine.models import Features, Prediction, ProfilePrediction, User
from score_engine.repository import ProfileRepository
from score_engine.service import ScoringService
from lifecycle.registry import Registry

profiles = ProfileRepository(os.environ["DATABASE_URL"])
redis = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
local = LocalFeatures()
service = ScoringService(profiles, RedisFeatures(redis), local, os.getenv("REPLICA", "A"))


registry = Registry(profiles.url, os.environ["MODEL_DIRECTORY"]) if os.getenv("MODEL_DIRECTORY") else None


async def reload_models():
    while True:
        await asyncio.sleep(1)
        try:
            await asyncio.to_thread(registry.refresh)
            service.routing = registry.routing
        except Exception:
            logging.exception("Model reload failed, keeping current routing")


@asynccontextmanager
async def lifespan(app):
    task = None
    try:
        await profiles.initialize()
        if registry:
            await asyncio.to_thread(registry.initialize)
            service.routing = registry.routing
            task = asyncio.create_task(reload_models())
        yield
    finally:
        if task:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        await redis.aclose()


app = FastAPI(title="Order scoring", lifespan=lifespan)


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.put("/profiles/{user_id:path}")
async def update_profile(user_id: str, features: Features):
    return {"cache_invalidated": await service.update_profile(user_id, features)}


@app.post("/score")
async def score(request: Features | User, user_id: str = "direct") -> ProfilePrediction | Prediction:
    if isinstance(request, Features):
        return service.routing.evaluate(request, user_id)[0]
    return await service.profile_prediction(request.user_id)
