"""Client POST latency and sampled backlog for one load-test phase."""
import math
import os
from collections import Counter
from datetime import datetime, timezone

import psycopg

from broker import QUEUE
from broker_links import broker_api


def backlog():
    queue = broker_api("queues/%2F/" + QUEUE)
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=2,
                         options="-c statement_timeout=2000") as db:
        pending, = db.execute("SELECT count(*) FROM outbox WHERE published_at IS NULL").fetchone()
    return {"ready": queue.get("messages_ready"), "outbox": pending}


class Phase:
    def __init__(self, name):
        self.name = name
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.latency_ms = Counter()
        self.last = {}
        self.peak = {}

    def sample(self, values):
        for key, value in values.items():
            if value is not None:
                self.last[key] = value
                self.peak[key] = max(value, self.peak.get(key, 0))

    def summary(self):
        accepted = sum(self.latency_ms.values())
        remaining = math.ceil(accepted * .99)
        p99 = None
        for ms, count in sorted(self.latency_ms.items()):
            remaining -= count
            if remaining <= 0:
                p99 = ms
                break
        return dict(name=self.name, started_at=self.started_at, accepted=accepted,
                    p99_ms=p99, last=self.last.copy(), peak=self.peak.copy())
