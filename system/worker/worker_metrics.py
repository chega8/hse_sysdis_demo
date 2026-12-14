from prometheus_client import Counter, Histogram

decisions = Counter("orders_worker_decisions", "Decisions committed by the worker.", ["decision"])
for decision in ("approved", "check_shipment"):
    decisions.labels(decision)

processing_seconds = Histogram(
    "orders_worker_processing_seconds", "Time spent handling a delivery before ack or nack.",
    buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10),
)

e2e_seconds = Histogram(
    "orders_decision_e2e_seconds", "Time from order creation to saving the decision, including queue wait.",
    buckets=(.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30, 60, 120, 180, 300, 600),
)
