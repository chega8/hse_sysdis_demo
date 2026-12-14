from base64 import b64encode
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
from broker_links import router as links_router, restore_links, scoring_delay

import psycopg
from fastapi import FastAPI, HTTPException
from redis import Redis, RedisError
from database import preview, reset, snapshot
from starlette.concurrency import run_in_threadpool
from redis_delay import router as delay_router, set_delay
from traffic import router as traffic_router, traffic
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from psycopg.rows import dict_row
from pydantic import BaseModel, Field, JsonValue

app = FastAPI(title="Разбор пути заказа")
app.include_router(traffic_router)
app.include_router(delay_router)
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


@app.get("/")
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
        return {
            **trace,
            "initial": initial,
            "final": recorded[-1]["tables"] if recorded else current_state(),
        }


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
    scoring_delay(False)
    set_delay(False)
    control_replay(ReplayControl(paused=False))
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
        tables = reset(db)
        # This Redis database is dedicated to the classroom feature cache.
        with Redis.from_url("redis://redis:6379/0", socket_timeout=1, socket_connect_timeout=1) as cache:
            cache.flushdb()
        for replica in ("scoring", "scoring-b"):
            with urlopen(Request(f"http://{replica}:8000/lab/clear-local", method="POST"), timeout=2):
                pass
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


def broker_api(path):
    credentials = pika.URLParameters(os.getenv(
        "AMQP_URL", "amqp://orders:local-demo@rabbitmq:5672/%2F"
    )).credentials
    token = b64encode(f"{credentials.username}:{credentials.password}".encode()).decode()
    request = Request("http://rabbitmq:15672/api/" + path, headers={"Authorization": "Basic " + token})
    with urlopen(request, timeout=3) as response:
        return json.load(response)


@app.get("/redis/keys")
def redis_keys():
    entries = {}
    try:
        with Redis.from_url("redis://redis:6379/0", socket_timeout=1, socket_connect_timeout=1) as cache:
            cursor = 0
            while True:
                cursor, keys = cache.scan(cursor, count=100)
                with cache.pipeline(transaction=False) as batch:
                    for key in keys:
                        batch.ttl(key)
                    for key, ttl in zip(keys, batch.execute()):
                        if ttl != -2:
                            entries[key] = ttl
                if cursor == 0:
                    break
    except RedisError as error:
        raise HTTPException(503, "Redis недоступен") from error
    return [{"key": key.decode(errors="backslashreplace"), "ttl": entries[key]} for key in sorted(entries)]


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
