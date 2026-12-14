"""Generate labeled classroom orders in the ML lab database."""

import random
from datetime import datetime, timedelta, timezone
from time import perf_counter
from uuid import uuid4

from psycopg.types.json import Jsonb
from score_engine.models import Features


def record_batch(registry, service, period, count):
    rng = random.Random(uuid4().int)
    now = datetime.now(timezone.utc)
    when = now - timedelta(days=7) if period == "reference" else now
    with registry.connection() as db:
        with db.cursor() as cursor:
            for _ in range(count):
                user_id = f"ml-{rng.randrange(10000)}"
                paid = rng.randrange(2, 20)
                unpaid = (
                    rng.randrange(25, 65) if period == "drift" else rng.randrange(0, 10)
                )
                features = Features(paid_orders=paid, unpaid_orders=unpaid)
                start = perf_counter()
                served, shadow = service.routing.evaluate(features, user_id)
                latency = round((perf_counter() - start) * 1000)
                # Independent simulated outcome; the model decision never enters this draw.
                label = rng.random() < (unpaid + 1) / (paid + unpaid + 2)
                oid = uuid4()
                cursor.execute(
                    "INSERT INTO orders(id,user_id,payload,created_at) VALUES (%s,%s,'{}',%s)",
                    (oid, user_id, when),
                )
                cursor.execute(
                    """INSERT INTO prediction_log(order_id,model_version,feature_version,features,
                    score,latency_ms,fallback_used,ts) VALUES (%s,%s,%s,%s,%s,%s,false,%s) RETURNING id""",
                    (
                        oid,
                        served.model_version,
                        served.feature_version,
                        Jsonb(features.model_dump()),
                        served.score,
                        latency,
                        when,
                    ),
                )
                pid = cursor.fetchone()[0]
                if shadow:
                    cursor.execute(
                        "INSERT INTO ml_shadow VALUES (%s,%s,%s)",
                        (pid, shadow.model_version, shadow.score),
                    )
                cursor.execute(
                    "INSERT INTO ml_outcomes VALUES (%s,%s,%s)",
                    (oid, label, when + timedelta(seconds=30)),
                )
    return {"recorded": count}
