"""Run on a healthy provider with fault simulation disabled."""
import json
import os
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

base = "http://127.0.0.1:" + os.getenv("PROVIDER_PORT", "8002") + "/notifications"


def post(body):
    request = Request(base, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=10) as response:
        return json.load(response), response.headers["Idempotency-Replayed"]


if __name__ == "__main__":
    body = {"notification_id": str(uuid4()), "order_id": str(uuid4()),
            "decision": "check_shipment", "seller_id": "olist-check"}
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(post, [body] * 24))
    receipt = results[0][0]
    assert all(row == receipt for row, _ in results)
    assert sorted(flag for _, flag in results) == ["false"] + ["true"] * 23
    try:
        post({**body, "seller_id": "another-seller"})
    except HTTPError as error:
        assert error.code == 409
    else:
        raise AssertionError("Expected conflict")
    with urlopen(base + "/" + body["notification_id"], timeout=5) as stored:
        assert json.load(stored) == receipt
    print("24 запроса, один приём, 23 повтора. Конфликт — 409. Запись совпадает с первым ответом.")
