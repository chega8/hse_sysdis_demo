from pathlib import Path


def migrate(db):
    with db.transaction():
        db.execute(Path(__file__).with_name("retries.sql").read_text())


def retry_allowed(db):
    # All replicas share ten retries per wall-clock second. First attempts are free.
    return db.execute("""
        INSERT INTO sender_retry_budget VALUES (true, date_trunc('second', clock_timestamp()), 1)
        ON CONFLICT (singleton) DO UPDATE SET window_start = EXCLUDED.window_start,
          used = CASE WHEN sender_retry_budget.window_start = EXCLUDED.window_start
                      THEN sender_retry_budget.used + 1 ELSE 1 END
        WHERE sender_retry_budget.window_start < EXCLUDED.window_start OR sender_retry_budget.used < 10
        RETURNING used
    """).fetchone() is not None


def defer_dlq(db, notification_id):
    db.execute("UPDATE notifications SET next_attempt_at = now() + interval '2 seconds' WHERE notification_id=%s",
               (notification_id,))


def mark_published(db, notification_id):
    db.execute("UPDATE notifications SET dlq_published_at=clock_timestamp(), next_attempt_at=NULL WHERE notification_id=%s",
               (notification_id,))


def mark_failed(db, notification_id, error):
    db.execute("UPDATE notifications SET status='failed', last_error=%s, next_attempt_at=NULL WHERE notification_id=%s",
               (error, notification_id))


def next_notification(db):
    return db.execute("""
        SELECT n.*, o.status AS decision, o.payload
        FROM notifications n JOIN orders o ON o.id=n.order_id
        WHERE (n.status='pending' OR (n.status='failed' AND n.dlq_published_at IS NULL))
          AND (n.next_attempt_at IS NULL OR n.next_attempt_at <= clock_timestamp())
        ORDER BY n.next_attempt_at NULLS FIRST, n.notification_id
        LIMIT 1 FOR UPDATE OF n SKIP LOCKED
    """).fetchone()


def defer_until_next_window(db, notification_id):
    db.execute("""UPDATE notifications SET next_attempt_at=date_trunc('second', clock_timestamp()) + interval '1 second'
                  WHERE notification_id=%s""", (notification_id,))


def record_attempt(db, notification_id, attempts):
    db.execute("""UPDATE notifications SET attempts=%s, next_attempt_at=clock_timestamp()+interval '15 seconds'
                  WHERE notification_id=%s""", (attempts, notification_id))


def lock_attempt(db, notification_id, attempts):
    return db.execute("""SELECT 1 FROM notifications WHERE notification_id=%s AND attempts=%s
                          AND status='pending' FOR UPDATE""", (notification_id, attempts)).fetchone()


def schedule_retry(db, notification_id, delay, detail):
    db.execute("""UPDATE notifications SET next_attempt_at=clock_timestamp()+make_interval(secs=>%s),
                  last_error=%s WHERE notification_id=%s""", (delay, detail, notification_id))


def mark_delivered(db, notification_id):
    db.execute("""UPDATE notifications SET status='delivered', next_attempt_at=NULL, last_error=NULL
                  WHERE notification_id=%s""", (notification_id,))
