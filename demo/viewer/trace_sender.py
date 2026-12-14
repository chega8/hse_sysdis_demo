from database import observe
from sender import main, post_notification


def observe_delivery(step, db, order_id, data):
    row = db.execute("""
        SELECT v.event_id FROM viewer_worker_runs v JOIN outbox o ON o.id = v.event_id
        WHERE o.order_id = %s AND o.event_type = 'order.created'
    """, (order_id,)).fetchone()
    if row:
        observe(step, db, row["event_id"], data)


def send(body, row):
    scenario = row["payload"].get("demo_provider")
    headers = {}
    if scenario == "permanent" or (scenario == "temporary" and row["attempts"] == 1):
        headers["X-Lab-Response"] = "503"
    elif scenario == "invalid":
        headers["X-Lab-Response"] = "422"
    return post_notification(body, headers)


if __name__ == "__main__":
    main(observe_delivery, send)
