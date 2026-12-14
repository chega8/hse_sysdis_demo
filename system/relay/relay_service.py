from broker import event_body, publish_event
from outbox_repository import mark_published, next_event


def publish_one(db, channel):
    with db.transaction():
        row = next_event(db)
        if row is None:
            return False
        publish_event(channel, event_body(row))
        mark_published(db, row["id"])
    return True
