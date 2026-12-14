import sqlite3
from contextlib import closing
from pathlib import Path

from provider_models import Receipt

DATABASE = Path("/data/provider.sqlite3")


def initialize():
    with closing(sqlite3.connect(DATABASE)) as db, db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS deliveries (
                notification_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                decision TEXT NOT NULL,
                accepted_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
            )
        """)


def read_receipt(db, notification_id):
    db.row_factory = sqlite3.Row
    row = db.execute("SELECT * FROM deliveries WHERE notification_id = ?", (str(notification_id),)).fetchone()
    if row is None:
        return None
    return Receipt(**row)


def insert_or_read(notification):
    with closing(sqlite3.connect(DATABASE)) as db, db:
        inserted = db.execute("""
            INSERT INTO deliveries (notification_id, order_id, decision) VALUES (?, ?, ?)
            ON CONFLICT(notification_id) DO NOTHING
        """, (str(notification.notification_id), str(notification.order_id), notification.decision)).rowcount
        receipt = read_receipt(db, notification.notification_id)
        return receipt, bool(inserted)


def lookup(notification_id):
    with closing(sqlite3.connect(DATABASE)) as db:
        return read_receipt(db, notification_id)
