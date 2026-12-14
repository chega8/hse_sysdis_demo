import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from redis.exceptions import RedisError
from score_engine.delivery import DeliveryRequest, DeliveryPrediction, predict_delivery
from score_engine.metrics import score_requests

delivery_store = Redis.from_url(os.getenv("OLIST_REDIS_URL", "redis://olist-store:6379/1"),
                                socket_connect_timeout=0.3, socket_timeout=0.3)


delivery_cache = Redis.from_url(os.getenv("OLIST_CACHE_URL", "redis://olist-store:6379/0"),
                                socket_connect_timeout=0.3, socket_timeout=0.3)


@asynccontextmanager
async def lifespan(app):
    try:
        yield
    finally:
        await delivery_store.aclose()
        await delivery_cache.aclose()


app = FastAPI(title="Order scoring", lifespan=lifespan)


@app.middleware("http")
async def count_scoring_requests(request, call_next):
    if request.method == "POST" and request.url.path == "/score":
        score_requests.inc()
    return await call_next(request)


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.post("/score")
async def score(http: Request, request: DeliveryRequest) -> DeliveryPrediction:
    try:
        return await predict_delivery(request.delivery, delivery_store, delivery_cache, getattr(http.state, "observe_features", None))
    except (OSError, RedisError, ValueError, KeyError) as error:
        logging.warning("Olist scoring unavailable: %s", error)
        raise HTTPException(503, "Delivery scoring unavailable") from error
