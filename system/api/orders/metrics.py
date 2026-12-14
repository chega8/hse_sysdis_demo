from time import perf_counter

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest

request_seconds = Histogram(
    "orders_api_request_seconds", "Duration of Orders API requests, including database access.",
    ["method", "route", "status"],
    buckets=(.005, .01, .025, .05, .075, .1, .25, .5, 1, 2.5, 5, 10),
)
# Export a zero baseline even before the first successful POST.
request_seconds.labels("POST", "/orders", "202")


def install(app):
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
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})
