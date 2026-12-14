"""Interactive scenarios against an isolated deployment of the real scoring engine."""

import asyncio
from contextlib import asynccontextmanager
from typing import Literal

import psycopg
from fastapi import HTTPException
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from dataset import record_batch
from lifecycle.analytics import initialize, monitor, train
from lifecycle.model import Artifact, bucket
from score_engine.models import Features
from scoring import app, lifespan, registry, service


@asynccontextmanager
async def lab_lifespan(application):
    async with lifespan(application):
        await asyncio.to_thread(initialize, registry)
        yield


app.router.lifespan_context = lab_lifespan


@app.middleware("http")
async def no_cache(request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/")
def home():
    return FileResponse("/lab/index.html")


@app.get("/ml/state")
def state():
    with registry.connection() as db:
        db.row_factory = dict_row
        models = db.execute(
            "SELECT * FROM models ORDER BY created_at,version"
        ).fetchall()
        release = db.execute(
            "SELECT active,trial,mode,previous FROM ml_release"
        ).fetchone()
    return dict(
        models=models,
        release=release,
        loaded=service.routing.active[0],
        **monitor(registry),
    )


class Candidate(BaseModel):
    version: str = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z0-9_.-]+$")
    kind: Literal["bad", "broken", "json"]
    artifact: Artifact | None = None


@app.post("/ml/register")
def register(candidate: Candidate):
    try:
        if candidate.kind == "bad":
            registry.register(
                candidate.version, Artifact(kind="constant", weights=(0.99,)), {}
            )
        elif candidate.kind == "json":
            if candidate.artifact is None:
                raise HTTPException(422, "Нужен JSON модели")
            registry.register(candidate.version, candidate.artifact, {})
        else:
            # A missing content-addressed object exercises the same release validation as a lost artifact.
            with registry.connection() as db:
                db.execute(
                    "INSERT INTO models(version,artifact_uri,status) VALUES (%s,%s,'candidate')",
                    (candidate.version, "0" * 64),
                )
    except psycopg.errors.UniqueViolation:
        raise HTTPException(409, "Эта версия уже существует")
    return {"version": candidate.version}


@app.get("/ml/artifact/{version}")
def artifact(version: str):
    with registry.connection() as db:
        row = db.execute(
            "SELECT artifact_uri FROM models WHERE version=%s", (version,)
        ).fetchone()
    if not row:
        raise HTTPException(404, "Версия отсутствует")
    try:
        return registry.load(row[0])
    except (ValueError, OSError):
        raise HTTPException(409, "Артефакт недоступен или повреждён")


class Release(BaseModel):
    action: Literal["shadow", "canary", "activate", "rollback"]
    version: str | None = None


@app.post("/ml/release")
def release(change: Release):
    try:
        registry.release(change.action, change.version)
    except (ValueError, OSError) as error:
        raise HTTPException(409, str(error))
    return {"accepted": True}


class Example(Features):
    user_id: str = Field(min_length=1, max_length=128)


@app.post("/ml/example")
def example(sample: Example):
    served, shadow = service.routing.evaluate(sample, sample.user_id)
    return dict(served=served, shadow=shadow, bucket=bucket(sample.user_id))


class Batch(BaseModel):
    period: Literal["today", "reference", "drift"]
    count: int = Field(default=100, ge=1, le=500)


@app.post("/ml/batch")
def batch(spec: Batch):
    return record_batch(registry, service, spec.period, spec.count)


@app.post("/ml/train")
def retrain():
    try:
        return {"version": train(registry)}
    except ValueError as error:
        raise HTTPException(409, str(error))
