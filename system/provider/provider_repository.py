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
        db.execute("CREATE TABLE IF NOT EXISTS inbox_state (id INTEGER PRIMARY KEY, cleared_through INTEGER NOT NULL)")
        db.execute("INSERT OR IGNORE INTO inbox_state VALUES (1, 0)")
        columns = {row[1] for row in db.execute("PRAGMA table_info(deliveries)")}
        if "message" not in columns:
            db.execute("ALTER TABLE deliveries ADD COLUMN message TEXT")
        if "seller_id" not in columns:
            db.execute("ALTER TABLE deliveries ADD COLUMN seller_id TEXT")


VISIBLE = "rowid > (SELECT cleared_through FROM inbox_state WHERE id = 1)"


def read_receipt(db, notification_id, inbox_only=False):
    db.row_factory = sqlite3.Row
    query = "SELECT * FROM deliveries WHERE notification_id = ?"
    if inbox_only:
        query += f" AND {VISIBLE}"
    row = db.execute(query, (str(notification_id),)).fetchone()
    if row is None:
        return None
    return Receipt(**row)


def insert_or_read(notification):
    with closing(sqlite3.connect(DATABASE)) as db, db:
        inserted = db.execute("""
            INSERT INTO deliveries (notification_id, order_id, decision, seller_id, message) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(notification_id) DO NOTHING
        """, (str(notification.notification_id), str(notification.order_id), notification.decision,
              notification.seller_id, notification.message)).rowcount
        if not inserted and notification.message is not None:
            db.execute("""UPDATE deliveries SET message=? WHERE notification_id=? AND message IS NULL
                          AND order_id=? AND decision=? AND seller_id IS ?""",
                       (notification.message, str(notification.notification_id), str(notification.order_id),
                        notification.decision, notification.seller_id))
        receipt = read_receipt(db, notification.notification_id)
        return receipt, bool(inserted)


def lookup(notification_id, inbox_only=False):
    with closing(sqlite3.connect(DATABASE)) as db:
        return read_receipt(db, notification_id, inbox_only)


def latest():
    with closing(sqlite3.connect(DATABASE)) as db:
        db.row_factory = sqlite3.Row
        return [Receipt(**row) for row in db.execute(f"SELECT * FROM deliveries WHERE {VISIBLE} ORDER BY rowid DESC LIMIT 50")]


def clear_inbox():
    with closing(sqlite3.connect(DATABASE)) as db, db:
        db.execute("UPDATE inbox_state SET cleared_through = (SELECT COALESCE(MAX(rowid), 0) FROM deliveries) WHERE id = 1")
