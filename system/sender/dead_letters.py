import json

import pika
from broker import connect_broker

DLQ = "notifications.dlq"


def publish(message):
    with connect_broker() as broker:
        channel = broker.channel()
        channel.queue_declare(queue=DLQ, durable=True)
        channel.confirm_delivery()
        channel.basic_publish("", DLQ, json.dumps(message), mandatory=True,
                              properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                                              message_id=message["notification_id"]))
