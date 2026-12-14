import os
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Request, Response

from orders import service
from orders.metrics import install
from orders.repository import OrderRepository
from orders.schemas import AcceptedOrder, NewOrder, OrderStatus

app = FastAPI(title="Orders API")
install(app, os.environ["DATABASE_URL"])
repository = OrderRepository(os.environ["DATABASE_URL"], os.getenv("REPLICA_URL"))


@app.post("/orders", status_code=202, response_model=AcceptedOrder)
def create_order(
    order: NewOrder,
    http_response: Response,
    request: Request,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
):
    try:
        result, replayed = service.create_order(
            repository, idempotency_key, order.user_id, order.payload,
            getattr(request.state, "observe_order", None),
        )
    except service.IdempotencyConflict as error:
        raise HTTPException(409, "Этот ключ уже использован для другого заказа") from error
    http_response.headers["Idempotency-Replayed"] = "true" if replayed else "false"
    return result


@app.get("/orders/{order_id}", response_model=OrderStatus)
def get_order(order_id: UUID, response: Response):
    row, source = service.get_order(repository, order_id)
    headers = {"X-Read-Source": source, "Cache-Control": "no-store"}
    if row is None:
        raise HTTPException(404, "Заказ не найден", headers=headers)
    response.headers.update(headers)
    return row
