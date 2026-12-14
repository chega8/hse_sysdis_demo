from prometheus_client import Counter, Histogram

cache_reads = Counter("scoring_cache_reads", "Completed cache lookups.", ["layer", "result"])
redis_calls = Counter("scoring_redis_calls", "Redis calls by operation and outcome.", ["operation", "outcome"])
breaker_skips = Counter("scoring_breaker_skips", "Profile reads served with defaults while the Redis breaker is open.")
feature_seconds = Histogram(
    "scoring_feature_load_seconds", "Time from profile lookup to resolved features.", ["source"],
    buckets=(.000005, .00001, .000025, .00005, .0001, .00025, .0005, .001, .0025, .005,
             .01, .025, .03, .05, .1, .25, .5, 1, 2.5, 5),
)

# Publish zero baselines so a first lookup is visible in a rate window.
for layer in ("l1", "redis"):
    for result in ("hit", "miss"):
        cache_reads.labels(layer, result)
for operation in ("get", "set", "delete"):
    for outcome in ("ok", "timeout", "error"):
        redis_calls.labels(operation, outcome)
for source in ("l1", "redis", "postgres", "defaults"):
    feature_seconds.labels(source)
