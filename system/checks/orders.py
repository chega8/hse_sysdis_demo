"""Run from system/: python3 checks/orders.py (requires the running Compose stack)."""
import json
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from delivery_example import ORDER

base = "http://127.0.0.1:" + os.getenv("ORDERS_PORT", "8000")
key = str(uuid4())
body = {**ORDER, "user_id": key}


def call(path, data=None, headers=None):
    raw = json.dumps(data).encode() if data is not None else None
    request = Request(base + path, data=raw, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        response = urlopen(request, timeout=30)
    except HTTPError as error:
        response = error
    with response:
        return response.status, json.load(response), response.headers.get("Idempotency-Replayed")


def post(data):
    return call("/orders", data, {"Idempotency-Key": key})


if __name__ == "__main__":
    start = Barrier(100)

    def send(_):
        start.wait(timeout=30)
        return post(body)

    with ThreadPoolExecutor(max_workers=100) as pool:
        results = list(pool.map(send, range(100)))
    assert all(status == 202 for status, _, _ in results)
    ids = {result["order_id"] for _, result, _ in results}
    assert len(ids) == 1
    assert [flag for _, _, flag in results].count("true") == 99
    order_id = ids.pop()
    status, order, _ = call("/orders/" + order_id)
    assert status == 200 and order["order_id"] == order_id
    assert order["status"] in {"created", "scoring", "approved", "check_shipment"}
    assert post({"payload": body["payload"], "user_id": key})[2] == "true"
    changed = {**body, "payload": {"delivery": {**body["payload"]["delivery"], "seller_state": "RJ"}}}
    assert post(changed)[0] == 409
    assert call("/orders/" + str(uuid4()))[0] == 404
    assert call("/orders", body)[0] == 422
    counts = subprocess.check_output([
        "docker", "compose", "exec", "-T", "db", "psql", "-U", "orders", "-d", "orders", "-Atc",
        f"""SELECT count(DISTINCT o.id), count(e.id) FROM orders o
            LEFT JOIN outbox e ON e.order_id = o.id WHERE o.user_id = '{key}'""",
    ], text=True).strip()
    assert counts == "1|1", counts
    print("100 × 202, один order_id, 99 повторов. В БД один заказ и одно событие.")
    print("Проверены GET, конфликт тела (409), неизвестный заказ (404) и отсутствующий ключ (422).")
