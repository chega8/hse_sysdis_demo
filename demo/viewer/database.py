"""One SQL statement gives all panels the same PostgreSQL visibility snapshot."""
import time

from psycopg.types.json import Jsonb

TABLES = {
    "orders": "created_at DESC, id",
    "idempotency_keys": "expires_at DESC, key",
    "outbox": "created_at DESC, id",
    "processed_events": "event_id",
    "notifications": "notification_id",
    "models": "created_at DESC, version",
    "user_features": "user_id",
    "prediction_log": "ts DESC, id",
}


def snapshot(db):
    columns = [
        f"(SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY {ordering}), '[]'::jsonb) FROM public.{name} t) AS {name}"
        for name, ordering in TABLES.items()
    ]
    return db.execute("SELECT " + ", ".join(columns)).fetchone()


def preview(db):
    columns = [
        f"(SELECT jsonb_build_object('total', (SELECT count(*) FROM public.{name}), "
        f"'rows', COALESCE(jsonb_agg(to_jsonb(t) ORDER BY {ordering}), '[]'::jsonb)) "
        f"FROM (SELECT * FROM public.{name} ORDER BY {ordering} LIMIT 5) t) AS {name}"
        for name, ordering in TABLES.items()
    ]
    return db.execute("SELECT " + ", ".join(columns)).fetchone()


def reset(db):
    db.execute("TRUNCATE viewer_worker_runs, " + ", ".join("public." + name for name in TABLES) + " RESTART IDENTITY")
    return snapshot(db)


def observe(step, db, event_id, data):
    # Only record orders submitted through the classroom viewer.
    with db.transaction():
        if not db.execute("SELECT 1 FROM viewer_worker_runs WHERE event_id = %s FOR UPDATE",
                          (event_id,)).fetchone():
            return
        frame = {"step": step, "at": time.time(), "tables": snapshot(db), "data": data}
        db.execute("UPDATE viewer_worker_runs SET frames = frames || %s WHERE event_id = %s",
                   (Jsonb([frame]), event_id))


def seed_traffic_profiles(db, paid, unpaid):
    rows = [(user_id, 9, 1) for user_id in paid[1:]]
    rows.extend((user_id, 1, 19) for user_id in unpaid[1:])
    if rows:
        with db.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO user_features (user_id, paid_orders, unpaid_orders) VALUES (%s, %s, %s) "
                "ON CONFLICT (user_id) DO NOTHING", rows,
            )
