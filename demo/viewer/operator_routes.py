import json
import os
import re
from functools import lru_cache
from pathlib import Path
from uuid import UUID
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg
from fastapi import APIRouter, HTTPException, Response
from fastapi.responses import FileResponse
from psycopg.rows import dict_row

router = APIRouter()


@router.get("/")
def operator():
    return FileResponse("operator.html")


@router.get("/operator.js")
def script():
    return FileResponse("operator.js", media_type="text/javascript")


@lru_cache(maxsize=32)
def threshold(version):
    if not version or not re.fullmatch(r"delivery-[0-9a-f]{20}", version):
        return None
    path = Path("/model_registry/olist") / version / "manifest.json"
    return json.loads(path.read_text()).get("decision_threshold") if path.is_file() else None


@router.get("/operator/orders")
def orders(review: bool = False):
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as db:
        rows = db.execute("""
            SELECT o.id, o.created_at, o.payload->'delivery' AS delivery, o.status, o.score,
                   o.model_version, p.features, p.fallback_used, n.status AS notification_status,
                   n.notification_id, v.request_trace IS NOT NULL AS tracked
            FROM orders o
            LEFT JOIN LATERAL (SELECT features, fallback_used FROM prediction_log
                               WHERE order_id=o.id ORDER BY id DESC LIMIT 1) p ON true
            LEFT JOIN notifications n ON n.order_id=o.id
            LEFT JOIN outbox e ON e.order_id=o.id AND e.event_type='order.created'
            LEFT JOIN viewer_worker_runs v ON v.event_id=e.id
            WHERE o.payload ? 'delivery' AND (NOT %s OR o.status='check_shipment')
            ORDER BY o.created_at DESC LIMIT 50
        """, (review,)).fetchall()
    return [{**row, "decision_threshold": threshold(row["model_version"])} for row in rows]


@router.get("/operator/orders/{order_id}/trace")
def trace(order_id: UUID):
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        row = db.execute("""SELECT v.request_trace FROM viewer_worker_runs v
                            JOIN outbox e ON e.id=v.event_id WHERE e.order_id=%s""", (order_id,)).fetchone()
    if not row or not row[0]:
        raise HTTPException(404, "Для этого заказа снимки не записаны")
    return row[0]


@router.get("/inbox")
def inbox_page():
    return FileResponse("inbox.html")


@router.get("/operator/inbox")
def inbox_messages(notification_id: UUID | None = None):
    url = "http://inbox:8000/notifications"
    if notification_id:
        url += f"/{notification_id}?inbox_only=true"
    try:
        with urlopen(url, timeout=2) as response:
            result = json.load(response)
            return [result] if notification_id else result
    except HTTPError as error:
        if error.code == 404:
            return []
        raise HTTPException(502, "Ошибка ящика уведомлений") from error
    except (OSError, URLError) as error:
        raise HTTPException(503, "Получатель временно недоступен") from error


@router.delete("/operator/inbox", status_code=204)
def clear_inbox():
    request = Request("http://inbox:8000/notifications", method="DELETE")
    try:
        with urlopen(request, timeout=2):
            return Response(status_code=204)
    except HTTPError as error:
        raise HTTPException(502, "Ошибка ящика уведомлений") from error
    except OSError as error:
        raise HTTPException(503, "Получатель временно недоступен") from error
