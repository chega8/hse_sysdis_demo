import json
import os
import time

import pika

QUEUE = "orders.events"


def connect_broker():
    params = pika.URLParameters(os.getenv("AMQP_URL", "amqp://orders:local-demo@rabbitmq:5672/%2F"))
    params.blocked_connection_timeout = 10
    params.socket_timeout = 5
    return pika.BlockingConnection(params)


def event_body(row):
    return {
        "event_id": str(row["id"]),
        "event_type": row["event_type"],
        "order_id": str(row["order_id"]),
        "payload": row["payload"],
    }


def publish_event(channel, event):
    channel.basic_publish(
        exchange="", routing_key=QUEUE, mandatory=True,
        body=json.dumps(event, ensure_ascii=False).encode(),
        properties=pika.BasicProperties(
            timestamp=int(time.time()), delivery_mode=2, content_type="application/json", message_id=event["event_id"],
        ),
    )
