from prometheus_client import Counter, Histogram

decisions = Counter("orders_worker_decisions", "Decisions committed by the worker.", ["decision"])
for decision in ("approved", "rejected"):
    decisions.labels(decision)

processing_seconds = Histogram(
    "orders_worker_processing_seconds", "Time spent handling a delivery before ack or nack.",
    buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10),
)
