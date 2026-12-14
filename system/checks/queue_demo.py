"""Send a real AMQP message through an isolated queue for this run."""
import json
import os
from uuid import uuid4

import pika


def round_trip(payload, interrupt=False):
    params = pika.URLParameters(os.getenv("AMQP_URL", "amqp://orders:local-demo@rabbitmq:5672/%2F"))
    params.socket_timeout = 5
    params.blocked_connection_timeout = 10
    message_id = str(uuid4())
    body = json.dumps(payload, ensure_ascii=False).encode()
    properties = pika.BasicProperties(message_id=message_id, content_type="application/json")
    frames = []
    with pika.BlockingConnection(params) as connection:
        channel = connection.channel()
        queue = channel.queue_declare(queue="", exclusive=True).method.queue

        def capture(step, data, redelivered=None):
            ready = channel.queue_declare(queue=queue, passive=True).method.message_count
            frames.append(dict(step=step, ready=ready, payload=data, redelivered=redelivered))

        def receive():
            delivery, props, received = channel.basic_get(queue, auto_ack=False)
            if not delivery or props.message_id != message_id or received != body:
                raise RuntimeError("Получатель не получил отправленное сообщение")
            capture("redelivery" if delivery.redelivered else "receive", json.loads(received), delivery.redelivered)
            return delivery.delivery_tag

        capture("send", payload)
        channel.confirm_delivery()
        channel.basic_publish("", queue, body, properties, mandatory=True)
        capture("publish", payload)
        delivery_tag = receive()
        if interrupt:
            channel.close()  # RabbitMQ requeues the unacknowledged delivery.
            channel = connection.channel()
            capture("requeue", payload)
            delivery_tag = receive()
        channel.basic_ack(delivery_tag)
        capture("ack", payload)
    return dict(message_id=message_id, queue=queue, frames=frames)


if __name__ == "__main__":
    for interrupt in (False, True):
        result = round_trip({"event_type": "order.created", "order_id": "demo-1"}, interrupt)
        observed = [(f["step"], f["ready"]) for f in result["frames"]]
        expected = [("send", 0), ("publish", 1), ("receive", 0)]
        if interrupt:
            expected += [("requeue", 1), ("redelivery", 0)]
        assert observed == expected + [("ack", 0)], observed
        print(observed)
