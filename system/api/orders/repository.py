from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


class OrderWrites:
    """All writes for one order use the same PostgreSQL transaction."""

    def __init__(self, db, key, observer):
        self.db = db
        self.key = key
        self.observer = observer

    def observe(self, step, order_id=None):
        if self.observer:
            self.observer(step, self.db, self.key, order_id)

    def claim_key(self, fingerprint):
        claimed = self.db.execute(
            """
            INSERT INTO idempotency_keys (key, request_hash, status, expires_at)
            VALUES (%s, %s, 'in_progress', now() + interval '1 day')
            ON CONFLICT (key) DO UPDATE SET
                request_hash = EXCLUDED.request_hash, status = 'in_progress',
                expires_at = EXCLUDED.expires_at, order_id = NULL, response = NULL
            WHERE idempotency_keys.expires_at <= now()
            RETURNING key
            """,
            (self.key, fingerprint),
        ).fetchone()
        if claimed:
            self.observe("claim")
        return claimed is not None

    def previous_request(self):
        saved = self.db.execute(
            "SELECT request_hash, response FROM idempotency_keys WHERE key = %s",
            (self.key,),
        ).fetchone()
        self.observe("lookup")
        return saved

    def insert_order(self, order_id, user_id, payload):
        self.db.execute(
            "INSERT INTO orders (id, user_id, payload) VALUES (%s, %s, %s)",
            (order_id, user_id, Jsonb(payload)),
        )
        self.observe("order", order_id)

    def enqueue_created_event(self, order_id, payload):
        self.db.execute(
            "INSERT INTO outbox (order_id, event_type, payload) VALUES (%s, 'order.created', %s)",
            (order_id, Jsonb(payload)),
        )
        self.observe("event", order_id)

    def save_response(self, order_id, response):
        self.db.execute(
            "UPDATE idempotency_keys SET status = 'done', order_id = %s, response = %s WHERE key = %s",
            (order_id, Jsonb(response), self.key),
        )
        self.observe("done", order_id)


class OrderRepository:
    def __init__(self, primary_url, replica_url):
        self.primary_url = primary_url
        self.replica_url = replica_url

    @contextmanager
    def transaction(self, key, observer=None):
        with psycopg.connect(self.primary_url, row_factory=dict_row) as db:
            writes = OrderWrites(db, key, observer)
            writes.observe("start")
            yield writes

    def read_status(self, order_id, prefer_primary):
        if self.replica_url and not prefer_primary:
            try:
                return self._read(self.replica_url, order_id), "replica"
            except psycopg.OperationalError:
                pass  # Replica unavailable. Retry once on the primary.
        return self._read(self.primary_url, order_id), "primary"

    @staticmethod
    def _read(url, order_id):
        with psycopg.connect(url, row_factory=dict_row, connect_timeout=2,
                             options="-c statement_timeout=2000") as db:
            return db.execute(
                "SELECT id AS order_id, status FROM orders WHERE id = %s", (order_id,)
            ).fetchone()
