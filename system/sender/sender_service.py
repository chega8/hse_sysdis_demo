import logging
import random
from http.client import HTTPException
from urllib.error import HTTPError

import pika

import dead_letters
import sender_repository as repository

MAX_ATTEMPTS = 4


def publish_failure(db, row, observe):
    body = {k: str(row[k]) for k in ("notification_id", "order_id", "decision")}
    message = {**body, "attempts": row["attempts"], "error": row["last_error"]}
    try:
        dead_letters.publish(message)
    except (OSError, pika.exceptions.AMQPError) as error:
        logging.warning("DLQ unavailable: %s", error)
        repository.defer_dlq(db, row["notification_id"])
        return
    repository.mark_published(db, row["notification_id"])
    observe("sender_dlq", db, row["order_id"], message)


def fail(db, row, error, observe):
    repository.mark_failed(db, row["notification_id"], error)
    observe("sender_failed", db, row["order_id"], {"attempt": row["attempts"], "error": error})


def deliver_one(db, observe, send):
    with db.transaction():
        row = repository.next_notification(db)
        if row is None:
            return False
        if row["status"] == "failed":
            publish_failure(db, row, observe)
            return True
        if row["attempts"] >= MAX_ATTEMPTS:
            fail(db, row, "Последняя попытка завершилась без подтверждённого результата", observe)
            return True
        if row["attempts"] and not repository.retry_allowed(db):
            repository.defer_until_next_window(db, row["notification_id"])
            return True
        row["attempts"] += 1
        # Persist the attempt before HTTP. Reclaim abandoned work after the 15 s lease.
        repository.record_attempt(db, row["notification_id"], row["attempts"])
        body = {k: str(row[k]) for k in ("notification_id", "order_id", "decision")}
        body["message"] = "Проверьте, готов ли заказ к отгрузке в обещанный срок."
        body["seller_id"] = row["payload"]["delivery"]["seller_id"]
        observe("sender_post", db, row["order_id"], {**body, "attempt": row["attempts"]})

    # A restarted sender may have claimed a newer attempt before this transaction starts.
    with db.transaction():
        owned = repository.lock_attempt(db, row["notification_id"], row["attempts"])
        if not owned:
            return True
        try:
            reply = send(body, row)
        except (OSError, HTTPException, ValueError) as error:
            code = error.code if isinstance(error, HTTPError) else None
            detail = f"HTTP {code}" if code else str(error)
            permanent = code is not None and 400 <= code < 500 and code not in (408, 425, 429)
            if permanent or row["attempts"] >= MAX_ATTEMPTS:
                fail(db, row, detail, observe)
            else:
                base = 2 ** (row["attempts"] - 1)
                delay = round(random.uniform(base, base * 1.5), 3)
                repository.schedule_retry(db, row["notification_id"], delay, detail)
                observe("sender_retry", db, row["order_id"], {"attempt": row["attempts"], "delay_s": delay, "error": detail})
            return True
        repository.mark_delivered(db, row["notification_id"])
        observe("sender_delivered", db, row["order_id"], reply)
    return True
