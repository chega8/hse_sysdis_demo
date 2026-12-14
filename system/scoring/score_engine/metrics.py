from contextlib import contextmanager

from redis.exceptions import RedisError, TimeoutError as RedisTimeoutError
from prometheus_client import Counter

score_requests = Counter("scoring_requests", "Incoming POST /score requests.")
redis_calls = Counter("scoring_redis_calls", "Redis calls by operation and outcome.", ["operation", "outcome"])
seller_history = Counter("scoring_seller_history", "Olist seller history lookup results.", ["result"])

history_cache = Counter("scoring_history_cache", "Seller history cache lookups.", ["result"])
score_source = Counter("scoring_score_source", "Source of the Olist prediction.", ["source"])
for result in ("hit", "miss", "bypass"):
    history_cache.labels(result)
for source in ("cache", "model"):
    score_source.labels(source)

for outcome in ("ok", "timeout", "error"):
    redis_calls.labels("get", outcome)
for result in ("found", "missing"):
    seller_history.labels(result)


@contextmanager
def measure_redis_call(operation):
    try:
        yield
    except (TimeoutError, RedisTimeoutError):
        redis_calls.labels(operation, "timeout").inc()
        raise
    except (RedisError, OSError):
        redis_calls.labels(operation, "error").inc()
        raise
    else:
        redis_calls.labels(operation, "ok").inc()
