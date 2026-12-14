from uuid import UUID

import worker_repository as repository
from scoring_client import predict
from worker_metrics import decisions


def process(db, event, observe, redelivered=False, checkpoint=None):
    event_id, order_id = UUID(event["event_id"]), UUID(event["order_id"])
    observe("worker_receive", db, event_id, {"redelivered": redelivered})
    with db.transaction():
        lease = repository.claim(db, event_id, order_id)
        if lease is None:
            existing = repository.event_status(db, event_id)
            if existing and existing["status"] == "done":
                observe("worker_duplicate", db, event_id, {})
                return True
            # An expired delivery can survive a classroom reset.
            return existing is None
        order = repository.start_scoring(db, order_id)
        observe("worker_claim", db, event_id, {})

    if checkpoint:
        checkpoint("after_claim")
    try:
        prediction, latency = predict(order["user_id"])
    except TimeoutError:
        observe("worker_timeout", db, event_id, {})
        raise
    observe("worker_score", db, event_id, {"user_id": order["user_id"], **prediction})
    status = "rejected" if prediction["score"] >= 0.5 else "approved"
    with db.transaction():
        if not repository.save_decision(db, event_id, lease["lease_until"], order_id, status, prediction, latency):
            return False
        observe("worker_commit", db, event_id, {"status": status})
    decisions.labels(status).inc()
    return True
