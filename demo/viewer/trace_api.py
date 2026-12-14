"""Install the classroom observer only when the viewer Compose overlay is used."""
import json

from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from main import app
from database import snapshot


@app.middleware("http")
async def trace_order(request, call_next):
    if request.url.path != "/orders" or request.headers.get("X-Learning-Trace") != "1":
        return await call_next(request)

    snapshots = []

    def observe(step, db, key, order_id=None):
        if step not in ("done", "lookup"):
            return
        if step == "done":
            db.execute("INSERT INTO viewer_worker_runs (event_id,cut) SELECT id,%s FROM outbox WHERE order_id = %s",
                       (request.headers.get("X-Worker-Cut") or None, order_id))
        snapshots.append({"step": step, "tables": snapshot(db)})

    request.state.observe_order = observe
    response = await call_next(request)
    body = json.loads(b"".join([part async for part in response.body_iterator]))
    return JSONResponse(jsonable_encoder({
        "status": response.status_code,
        "response": body,
        "replayed": response.headers.get("Idempotency-Replayed") == "true",
        "snapshots": snapshots,
    }))
