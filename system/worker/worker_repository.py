from psycopg.types.json import Jsonb

LEASE_SECONDS = 10


def claim(db, event_id, order_id):
    # The DB-generated expiry also fences off a previous owner after takeover.
    return db.execute("""
        INSERT INTO processed_events (event_id, status, lease_until)
        SELECT id, 'in_progress', clock_timestamp() + make_interval(secs => %s)
        FROM outbox WHERE id = %s AND order_id = %s AND event_type = 'order.created'
        ON CONFLICT (event_id) DO UPDATE SET lease_until = EXCLUDED.lease_until
        WHERE processed_events.status = 'in_progress'
          AND processed_events.lease_until <= clock_timestamp()
        RETURNING lease_until
    """, (LEASE_SECONDS, event_id, order_id)).fetchone()


def event_status(db, event_id):
    return db.execute("SELECT status FROM processed_events WHERE event_id = %s",
                          (event_id,)).fetchone()


def start_scoring(db, order_id):
    return db.execute("UPDATE orders SET status = 'scoring' WHERE id = %s RETURNING user_id, payload",
                       (order_id,)).fetchone()


def save_decision(db, event_id, lease_until, order_id, status, prediction, latency):
    owned = db.execute("""
        UPDATE processed_events SET status = 'done', lease_until = NULL
        WHERE event_id = %s AND status = 'in_progress' AND lease_until = %s
          AND lease_until > clock_timestamp() RETURNING event_id
    """, (event_id, lease_until)).fetchone()
    if not owned:
        return None
    values = (prediction["model_version"], prediction["feature_version"], prediction["score"])
    db.execute("UPDATE orders SET status = %s, model_version = %s, feature_version = %s, score = %s WHERE id = %s",
               (status, *values, order_id))
    db.execute("""
        INSERT INTO prediction_log (order_id, model_version, feature_version, score, features, latency_ms, fallback_used)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (order_id, *values, Jsonb(prediction["features"]), latency, prediction["fallback_used"]))
    if prediction.get("decision") != "approved":
        db.execute("INSERT INTO notifications (order_id, status) VALUES (%s, 'pending')", (order_id,))
    return db.execute("""
        SELECT GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - created_at))) AS seconds
        FROM orders WHERE id = %s
    """, (order_id,)).fetchone()["seconds"]
