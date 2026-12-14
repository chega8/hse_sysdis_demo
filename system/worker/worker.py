"""Consume order.created. RabbitMQ retains each delivery until the decision commits."""
import json
import logging
import os
import time
from uuid import UUID

import pika
import psycopg
from psycopg.rows import dict_row
from broker import QUEUE, connect_broker
from prometheus_client import start_http_server

from worker_metrics import processing_seconds
from worker_service import process


def ignore_step(step, db, event_id, data):
    pass


def consume(channel, db, observe=ignore_step, checkpoint=None):
    def delivered(ch, method, properties, body):
        event = json.loads(body)
        event_id = UUID(event["event_id"])

        def check(stage):
            checkpoint(stage, db, event_id, ch.connection)

        with processing_seconds.time():
            acknowledge = process(db, event, observe, method.redelivered, check if checkpoint else None)
        if acknowledge:
            if checkpoint:
                check("before_ack")
            ch.basic_ack(method.delivery_tag)
            observe("worker_ack", db, event_id, {})
        else:
            ch.connection.sleep(0.5)
            ch.basic_nack(method.delivery_tag, requeue=True)
            observe("worker_requeue", db, event_id, {})

    channel.queue_declare(queue=QUEUE, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(QUEUE, delivered, auto_ack=False)
    channel.start_consuming()


def main(observe=ignore_step, checkpoint=None):
    start_http_server(9101)
    while True:
        try:
            with connect_broker() as broker, psycopg.connect(
                os.environ["DATABASE_URL"], autocommit=True, row_factory=dict_row,
            ) as db:
                consume(broker.channel(), db, observe, checkpoint)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError, ValueError, KeyError) as error:
            logging.warning("Worker reconnecting: %s", error)
            time.sleep(1)


if __name__ == "__main__":
    main()
