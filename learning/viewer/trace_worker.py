import os

import pika
from fastapi import HTTPException

from broker_links import switch
from database import observe
from worker import main

replica = os.environ["WORKER_REPLICA"]


def record(step, db, event_id, data):
    observe(step, db, event_id, {**data, "worker": replica})


def checkpoint(stage, db, event_id, connection):
    # The row lock orders the cut frame before redelivery on the other replica.
    with db.transaction():
        allowed = [stage, "pause_ack"] if stage == "before_ack" else [stage]
        row = db.execute(
            "SELECT cut FROM viewer_worker_runs WHERE event_id=%s AND cut=ANY(%s) FOR UPDATE",
            (event_id, allowed),
        ).fetchone()
        if not row:
            return
        db.execute("UPDATE viewer_worker_runs SET cut=NULL WHERE event_id=%s", (event_id,))
        pause = row["cut"] == "pause_ack"
        record("worker_pause" if pause else "worker_cut", db, event_id, {"stage": stage})
        if not pause:
            try:
                switch("worker-" + replica.lower(), False)
            except HTTPException as error:
                raise OSError("Не удалось отключить соединение worker") from error
    if pause:
        connection.sleep(20)
    else:
        raise pika.exceptions.StreamLostError("Classroom broker connection cut")


if __name__ == "__main__":
    main(record, checkpoint)
