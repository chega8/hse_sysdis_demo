from contextlib import asynccontextmanager

import psycopg

from .models import Features


class ProfileRepository:
    def __init__(self, url):
        self.url = url

    def connect(self):
        return psycopg.AsyncConnection.connect(self.url, connect_timeout=2)

    async def initialize(self):
        async with await self.connect() as db:
            await db.execute("SELECT pg_advisory_xact_lock(841012)")
            await db.execute("""
                CREATE TABLE IF NOT EXISTS user_features (
                    user_id text PRIMARY KEY,
                    paid_orders integer NOT NULL CHECK (paid_orders >= 0),
                    unpaid_orders integer NOT NULL CHECK (unpaid_orders >= 0)
                )
            """)

    @asynccontextmanager
    async def locked_profile(self, user_id):
        async with await self.connect() as db:
            await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (user_id,))
            yield ProfileTransaction(db, user_id)


class ProfileTransaction:
    def __init__(self, db, user_id):
        self.db = db
        self.user_id = user_id

    async def get(self):
        result = await self.db.execute(
            "SELECT paid_orders, unpaid_orders FROM user_features WHERE user_id=%s", (self.user_id,)
        )
        row = await result.fetchone()
        if row is not None:
            return Features(paid_orders=row[0], unpaid_orders=row[1])

    async def save(self, features):
        await self.db.execute("""
            INSERT INTO user_features (user_id, paid_orders, unpaid_orders) VALUES (%s, %s, %s)
            ON CONFLICT (user_id) DO UPDATE SET paid_orders=EXCLUDED.paid_orders,
                unpaid_orders=EXCLUDED.unpaid_orders
        """, (self.user_id, features.paid_orders, features.unpaid_orders))
