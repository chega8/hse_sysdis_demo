import logging
import os
import time

import psycopg
from psycopg.rows import dict_row

from provider_client import post_notification
from sender_repository import migrate
from sender_service import deliver_one


def main(observe=lambda step, db, order_id, data: None, send=lambda body, row: post_notification(body)):
    migrated = False
    while True:
        try:
            with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row, autocommit=True) as db:
                if not migrated:
                    migrate(db)
                    migrated = True
                while True:
                    if not deliver_one(db, observe, send):
                        time.sleep(.25)
        except psycopg.Error as error:
            logging.warning("Sender reconnecting: %s", error)
            time.sleep(1)


if __name__ == "__main__":
    main()
