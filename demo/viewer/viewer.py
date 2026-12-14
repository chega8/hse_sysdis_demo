import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

import pika
from queue_demo import round_trip
from broker import QUEUE, connect_broker, event_body, publish_event
from uuid import UUID
from typing import Literal
from broker_links import broker_api, router as links_router, restore_links, delays, set_delay

import psycopg
from fastapi import FastAPI, HTTPException
from redis import Redis, RedisError
from order_examples import HISTORY, router as examples_router
from operator_routes import router as operator_router
from psycopg.types.json import Jsonb
from database import preview, reset, snapshot
from starlette.concurrency import run_in_threadpool
from traffic import router as traffic_router, traffic
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from psycopg.rows import dict_row
from pydantic import BaseModel, Field, JsonValue


app = FastAPI(title="Разбор пути заказа")
app.include_router(operator_router)
app.include_router(examples_router)
app.include_router(traffic_router)
app.include_router(links_router)


class Attempt(BaseModel):
    cut: Literal["", "after_claim", "before_ack", "pause_ack"] = ""
    key: str = Field(pattern=r"^[!-~]{1,255}$")
    body: JsonValue


@app.on_event("startup")
def prepare_worker_history():
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS viewer_worker_runs (
                event_id uuid PRIMARY KEY, frames jsonb NOT NULL DEFAULT '[]'::jsonb
            )
        """)
        db.execute("ALTER TABLE viewer_worker_runs ADD COLUMN IF NOT EXISTS cut text")
        db.execute("ALTER TABLE viewer_worker_runs ADD COLUMN IF NOT EXISTS request_trace jsonb")


@app.get("/worker/{event_id}")
def worker_frames(event_id: UUID):
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        row = db.execute("SELECT frames FROM viewer_worker_runs WHERE event_id = %s", (event_id,)).fetchone()
    return {"frames": row[0] if row else [], "tracked": bool(row)}


@app.post("/worker/{event_id}/repeat")
def repeat_delivery(event_id: UUID):
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
        row = db.execute("""
            SELECT o.* FROM outbox o JOIN processed_events p ON p.event_id = o.id
            JOIN viewer_worker_runs v ON v.event_id = o.id
            WHERE o.id = %s AND p.status = 'done'
        """, (event_id,)).fetchone()
    if not row:
        raise HTTPException(409, "Сначала дождитесь обработки события")
    with connect_broker() as broker:
        channel = broker.channel()
        channel.confirm_delivery()
        publish_event(channel, event_body(row))
    return {"event_id": event_id}


@app.get("/snapshots")
def index():
    # Deliver the matching markup and event handlers in a single response.
    html = Path("index.html").read_text()
    script = Path("timeline.js").read_text()
    return HTMLResponse(
        html.replace('<script src="/timeline.js"></script>', f"<script>{script}</script>"),
        headers={"Cache-Control": "no-store"},
    )


@app.post("/run")
def run(attempt: Attempt):
    initial = current_state()
    request = Request(
        "http://api:8000/orders", data=json.dumps(attempt.body).encode(),
        headers={"X-Learning-Trace": "1", "X-Worker-Cut": attempt.cut, "Idempotency-Key": attempt.key, "Content-Type": "application/json"},
    )
    try:
        upstream = urlopen(request, timeout=15)
    except HTTPError as error:
        upstream = error
    except (TimeoutError, URLError) as error:
        raise HTTPException(502, "Orders API не ответил") from error
    with upstream:
        trace = json.load(upstream)
        recorded = trace.pop("snapshots")
        result = {
            **trace,
            "initial": initial,
            "final": recorded[-1]["tables"] if recorded else current_state(),
        }

        if result["status"] == 202 and not result["replayed"]:
            with psycopg.connect(os.environ["DATABASE_URL"]) as db:
                db.execute("""UPDATE viewer_worker_runs v SET request_trace=%s FROM outbox e
                              WHERE e.id=v.event_id AND e.order_id=%s""",
                           (Jsonb({"request": attempt.model_dump(), "result": result}), result["response"]["order_id"]))
        return result


def replica_connection():
    return psycopg.connect(os.environ["REPLICA_URL"], autocommit=True, connect_timeout=2,
                           options="-c statement_timeout=2000")


@app.get("/replication")
def replay_state():
    with replica_connection() as db:
        return {"paused": db.execute("SELECT pg_is_wal_replay_paused()").fetchone()[0]}


class ReplayControl(BaseModel):
    paused: bool


@app.post("/replication")
def control_replay(control: ReplayControl):
    with replica_connection() as db:
        if control.paused:
            db.execute("SELECT pg_wal_replay_pause()")
        else:
            db.execute("SELECT pg_wal_replay_resume()")
        return {"paused": db.execute("SELECT pg_is_wal_replay_paused()").fetchone()[0]}


@app.get("/status-read/{order_id}")
def status_read(order_id: UUID):
    try:
        upstream = urlopen(f"http://api:8000/orders/{order_id}", timeout=6)
    except HTTPError as error:
        if error.code != 404:
            raise HTTPException(502, "Не удалось проверить статус заказа") from error
        upstream = error
    with upstream:
        body = json.load(upstream)
        source = upstream.headers["X-Read-Source"]
        data = {"order_id": order_id, "HTTP": upstream.status, "body": body, "source": source}
    tables = current_state()
    primary = next((row["status"] for row in tables["orders"] if row["id"] == str(order_id)), None)
    if source == "replica":
        replica = body.get("status")
    else:
        primary = body.get("status")
        try:
            with replica_connection() as db:
                row = db.execute("SELECT status FROM orders WHERE id=%s", (order_id,)).fetchone()
                replica = row[0] if row else None
        except psycopg.OperationalError:
            replica = "Недоступна"
    return {"step": "status_read", "at": time.time(), "data": {**data, "primary": primary, "replica": replica},
            "tables": tables}


@app.get("/relay/{event_id}")
def publication(event_id: UUID):
    tables = current_state()
    row = next((r for r in tables["outbox"] if r["id"] == str(event_id)), None)
    if row is None:
        raise HTTPException(404, "Событие отсутствует")
    if row["published_at"] is None:
        return {"published": False}
    return {"published": True, "event": event_body(row), "tables": tables}


def current_state():
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
        return snapshot(db)


@app.get("/state")
def state():
    return current_state()


@app.get("/state/preview")
def table_preview():
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
        return preview(db)


class ResetRequest(BaseModel):
    confirm: bool


@app.post("/reset")
async def reset_demo(action: ResetRequest):
    if not action.confirm:
        raise HTTPException(400, "Для очистки требуется подтверждение")
    async with traffic.lock:
        await traffic.stop()
        return await run_in_threadpool(clear_system)


def clear_system():
    restore_links()
    for link in delays:
        set_delay(link, False)
    control_replay(ReplayControl(paused=False))
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
        tables = reset(db)
        # TRUNCATE holds the outbox lock until commit, including during the purge.
        with connect_broker() as broker:
            channel = broker.channel()
            for name in (QUEUE, "notifications.dlq"):
                channel.queue_declare(queue=name, durable=True)
                channel.queue_purge(queue=name)
        return tables


@app.get("/traffic.js")
def traffic_script():
    return FileResponse("traffic.js", media_type="text/javascript")


@app.get("/timeline.js")
def timeline_script():
    return FileResponse("timeline.js", media_type="text/javascript")


@app.get("/viewer.css")
def viewer_styles():
    return FileResponse("viewer.css", media_type="text/css")


@app.get("/queue")
def queue_page():
    return RedirectResponse("/#queue")


@app.get("/redis/overview/{store}")
def redis_overview(store: Literal["olist", "cache"]):
    url = os.getenv("OLIST_CACHE_URL" if store == "cache" else "OLIST_REDIS_URL")
    if not url:
        return {"configured": False}
    try:
        with Redis.from_url(url, decode_responses=True, socket_timeout=1, socket_connect_timeout=1) as client:
            # Show the seller/day keys used by the load generator without scanning the ETL dataset.
            keys = [f"delivery:v1:seller:{seller}:{day}" for seller, day in HISTORY]
            with client.pipeline(transaction=False) as batch:
                batch.dbsize()
                batch.info("commandstats")
                for key in keys:
                    batch.ttl(key)
                size, stats, *ttls = batch.execute()
            return {"configured": True, "size": size, "get_calls": stats.get("cmdstat_get", {}).get("calls", 0),
                    "keys": [{"key": k, "ttl": ttl} for k, ttl in sorted(zip(keys, ttls)) if ttl != -2]}
    except RedisError as error:
        raise HTTPException(503, "Redis недоступен") from error


@app.get("/queue/metrics")
def queue_metrics():
    try:
        queue = broker_api("queues/%2F/" + QUEUE)
        policy = queue.get("effective_policy_definition") or {}
        args = queue.get("arguments", {})
        exchange = args.get("x-dead-letter-exchange", policy.get("dead-letter-exchange"))
        routing_key = args.get("x-dead-letter-routing-key", policy.get("dead-letter-routing-key", QUEUE))
        dlq = None
        if exchange == "":
            try:
                dlq = broker_api("queues/%2F/" + quote(routing_key, safe="")).get("messages")
            except HTTPError as error:
                if error.code != 404:
                    raise
    except (OSError, ValueError) as error:
        raise HTTPException(503, "Нет данных мониторинга RabbitMQ") from error
    stats = queue.get("message_stats", {})
    return {
        "dlq": dlq,
        "dead_letter_exchange": exchange,
        "ready": queue.get("messages_ready"),
        "unacked": queue.get("messages_unacknowledged"),
        "consumers": queue.get("consumers"),
        "publish_rate": stats.get("publish_details", {}).get("rate", 0),
        "ack_rate": stats.get("ack_details", {}).get("rate", 0),
        "redelivered": stats.get("redeliver", 0),
    }


class QueueAttempt(BaseModel):
    payload: dict[str, JsonValue]
    interrupt: bool = False


@app.post("/queue/run")
def queue_run(attempt: QueueAttempt):
    try:
        tables = current_state()
        return {**round_trip(attempt.payload, attempt.interrupt), "tables": tables}
    except pika.exceptions.AMQPError as error:
        raise HTTPException(503, "Не удалось завершить обмен с RabbitMQ") from error
