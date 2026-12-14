"""Run from system/ with the Compose stack up; also works with PROVIDER_LOSE_FIRST_REPLY=1."""
import json
import os
import subprocess
import time
from urllib.request import urlopen
from uuid import uuid4

from orders import call
from delivery_example import ORDER


def query(order_id):
    sql = f"SELECT notification_id, status FROM notifications WHERE order_id = '{order_id}'"
    result = subprocess.check_output(["docker", "compose", "exec", "-T", "db", "psql",
                                      "-U", "orders", "-d", "orders", "-Atc", sql], text=True)
    return result.strip().partition("|")


if __name__ == "__main__":
    status, result, _ = call("/orders", ORDER, {"Idempotency-Key": str(uuid4())})
    assert status == 202
    order_id = result["order_id"]
    for _ in range(100):
        notification_id, _, status = query(order_id)
        if status == "delivered":
            break
        assert status in ("", "pending"), status
        time.sleep(.25)
    else:
        raise AssertionError("Sender did not confirm delivery")
    base = "http://127.0.0.1:" + os.getenv("PROVIDER_PORT", "8002")
    with urlopen(base + "/notifications/" + notification_id, timeout=5) as res:
        receipt = json.load(res)
    assert receipt["order_id"] == order_id and receipt["decision"] == "check_shipment"
    assert receipt["notification_id"] == notification_id
    print(f"{notification_id}: delivered, provider accepted at {receipt['accepted_at']}")
