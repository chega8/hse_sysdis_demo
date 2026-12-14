from time import perf_counter

from fastapi import Response
import psycopg
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, Histogram, generate_latest

request_seconds = Histogram(
    "orders_api_request_seconds", "Duration of Orders API requests, including database access.",
    ["method", "route", "status"],
    buckets=(.005, .01, .025, .05, .075, .1, .25, .5, 1, 2.5, 5, 10),
)
# Export a zero baseline even before the first successful POST.
request_seconds.labels("POST", "/orders", "202")
pending_rows = Gauge("orders_pipeline_pending_rows", "Current unfinished rows in PostgreSQL.", ["stage"])
for stage in ("outbox", "notifications", "processed_events"):
    pending_rows.labels(stage)
unprocessed_orders = Gauge("orders_unprocessed_orders", "Orders without a saved decision.", ["age"])
for age in ("all", "over_60s"):
    unprocessed_orders.labels(age)


def install(app, primary_url):
    @app.middleware("http")
    async def measure(request, call_next):
        start = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            if route and route.path in ("/orders", "/orders/{order_id}"):
                request_seconds.labels(request.method, route.path, str(status)).observe(perf_counter() - start)

    @app.get("/metrics", include_in_schema=False)
    def metrics():
        try:
            with psycopg.connect(primary_url, autocommit=True, connect_timeout=1,
                                 options="-c statement_timeout=1000") as db:
                row = db.execute("""
                    WITH unprocessed AS (
                        SELECT count(*) AS total,
                               count(*) FILTER (WHERE created_at < clock_timestamp() - interval '1 minute') AS aged
                        FROM orders WHERE score IS NULL
                    )
                    SELECT
                        (SELECT count(*) FROM outbox WHERE published_at IS NULL),
                        (SELECT count(*) FROM notifications WHERE status = 'pending'),
                        (SELECT count(*) FROM processed_events WHERE status = 'in_progress'),
                        unprocessed.total, unprocessed.aged
                    FROM unprocessed
                """).fetchone()
            for stage, value in zip(("outbox", "notifications", "processed_events"), row[:3]):
                pending_rows.labels(stage).set(value)
            for age, value in zip(("all", "over_60s"), row[3:]):
                unprocessed_orders.labels(age).set(value)
        except psycopg.Error:
            for stage in ("outbox", "notifications", "processed_events"):
                pending_rows.labels(stage).set(float("nan"))
            for age in ("all", "over_60s"):
                unprocessed_orders.labels(age).set(float("nan"))
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})
