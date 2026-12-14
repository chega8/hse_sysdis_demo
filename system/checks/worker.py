"""Run from system/ against a running stack. Re-publish one completed event."""
import json
import subprocess
import time
from uuid import uuid4

from orders import call


def sql(statement):
    return subprocess.check_output(["docker", "compose", "exec", "-T", "db", "psql",
                                    "-U", "orders", "-d", "orders", "-Atc", statement], text=True).strip()


if __name__ == "__main__":
    status, result, _ = call("/orders", {"user_id": "demo-unpaid", "payload": {}},
                             {"Idempotency-Key": str(uuid4())})
    assert status == 202
    order_id = result["order_id"]
    for _ in range(100):
        if call("/orders/" + order_id)[1]["status"] == "rejected":
            break
        time.sleep(.2)
    else:
        raise AssertionError("Worker did not reject the demo order")
    # Read the event in the container so its AMQP envelope matches the relay.
    replay = """
import json, os, sys
import pika, psycopg
from psycopg.rows import dict_row
from relay import QUEUE, connect_broker, event_body
with psycopg.connect(os.environ['DATABASE_URL'], row_factory=dict_row) as db:
    row = db.execute('SELECT * FROM outbox WHERE order_id = %s', (sys.argv[1],)).fetchone()
with connect_broker() as broker:
    channel = broker.channel()
    channel.confirm_delivery()
    channel.basic_publish('', QUEUE, json.dumps(event_body(row)), mandatory=True,
                          properties=pika.BasicProperties(message_id=str(row['id']), delivery_mode=2))
"""
    subprocess.run(["docker", "compose", "exec", "-T", "-w", "/relay", "relay", "python", "-c",
                    replay, order_id], check=True)
    # Wait until the broker reports all deliveries settled, including the duplicate.
    for _ in range(30):
        queues = subprocess.check_output(["docker", "compose", "exec", "-T", "rabbitmq", "rabbitmqctl",
                                         "-q", "list_queues", "name", "messages", "--formatter=json"], text=True)
        if any(row["name"] == "orders.events" and row["messages"] == 0 for row in json.loads(queues)):
            break
        time.sleep(.5)
    else:
        raise AssertionError("Queue did not drain")
    counts = sql(f"""SELECT (SELECT count(*) FROM prediction_log WHERE order_id='{order_id}'),
                         (SELECT count(*) FROM notifications WHERE order_id='{order_id}'),
                         (SELECT status FROM processed_events WHERE event_id IN
                              (SELECT id FROM outbox WHERE order_id='{order_id}'))""")
    assert counts == "1|1|done", counts
    print("Две публикации, один прогноз, одно уведомление. Заказ rejected, событие done.")
