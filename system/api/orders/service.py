import hashlib
import json
import secrets
import time
from uuid import UUID

from .repository import OrderRepository

PRIMARY_WINDOW_MS = 5000


class IdempotencyConflict(Exception):
    pass


def new_order_id():
    # UUIDv7 carries creation time across API instances without a routing lookup.
    timestamp = time.time_ns() // 1_000_000
    return UUID(int=(timestamp << 80) | (7 << 76) | (secrets.randbits(12) << 64)
                | (2 << 62) | secrets.randbits(62))


def create_order(repository: OrderRepository, key, user_id, payload, observer=None):
    canonical = json.dumps({"user_id": user_id, "payload": payload}, sort_keys=True, separators=(",", ":"))
    fingerprint = hashlib.sha256(canonical.encode()).hexdigest()
    with repository.transaction(key, observer) as writes:
        if not writes.claim_key(fingerprint):
            saved = writes.previous_request()
            if saved["request_hash"] != fingerprint:
                raise IdempotencyConflict
            return saved["response"], True

        order_id = new_order_id()
        response = {"order_id": str(order_id)}
        writes.insert_order(order_id, user_id, payload)
        writes.enqueue_created_event(order_id, response)
        writes.save_response(order_id, response)
        return response, False


def get_order(repository: OrderRepository, order_id: UUID):
    age_ms = time.time_ns() // 1_000_000 - (order_id.int >> 80)
    recent = order_id.version == 7 and 0 <= age_ms < PRIMARY_WINDOW_MS
    return repository.read_status(order_id, prefer_primary=recent)
