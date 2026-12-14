import os
from uuid import UUID

import psycopg
from fastapi.concurrency import run_in_threadpool
from psycopg.rows import dict_row

from database import observe
from scoring import app


@app.middleware("http")
async def trace_features(request, call_next):
    event = request.headers.get("X-Viewer-Event")
    if event and request.url.path == "/score":
        def record(data):
            with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
                observe("seller_history", db, UUID(event), data)

        async def capture(data):
            await run_in_threadpool(record, data)

        request.state.observe_features = capture
    return await call_next(request)
