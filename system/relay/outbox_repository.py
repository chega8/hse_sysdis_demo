def next_event(db):
    return db.execute("""
        SELECT id, event_type, order_id, payload FROM outbox
        WHERE published_at IS NULL ORDER BY created_at, id
        LIMIT 1 FOR UPDATE SKIP LOCKED
    """).fetchone()


def mark_published(db, event_id):
    db.execute("UPDATE outbox SET published_at = clock_timestamp() WHERE id = %s", (event_id,))
