"""Publish committed outbox events with at-least-once delivery."""
import logging
import os
import time

import pika
import psycopg
from psycopg.rows import dict_row

from broker import QUEUE, connect_broker, event_body
from relay_service import publish_one


def main():
    while True:
        try:
            with connect_broker() as broker, psycopg.connect(
                os.environ["DATABASE_URL"], autocommit=True, row_factory=dict_row,
            ) as db:
                channel = broker.channel()
                channel.queue_declare(queue=QUEUE, durable=True)
                channel.confirm_delivery()
                while True:
                    if not publish_one(db, channel):
                        broker.sleep(0.25)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError) as error:
            logging.warning("Relay will retry: %s", error)
            time.sleep(1)


if __name__ == "__main__":
    main()
