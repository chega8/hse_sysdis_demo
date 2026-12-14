from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, HTTPException, Response

import provider_repository as repository
import provider_service as service
from provider_models import Notification, Receipt


@asynccontextmanager
async def lifespan(app: FastAPI):
    repository.initialize()
    yield


app = FastAPI(title="Notification inbox", lifespan=lifespan)


@app.post("/notifications")
def accept(notification: Notification, response: Response) -> Receipt:
    try:
        receipt, inserted = service.accept(notification)
    except service.NotificationConflict as error:
        raise HTTPException(409, "Этот notification_id уже принят с другими данными") from error
    except service.ProviderFailure as error:
        raise HTTPException(500, "Учебный сбой провайдера") from error
    response.headers["Idempotency-Replayed"] = "false" if inserted else "true"
    return receipt


@app.get("/notifications")
def inbox() -> list[Receipt]:
    return repository.latest()


@app.delete("/notifications", status_code=204)
def clear_inbox():
    repository.clear_inbox()
    return Response(status_code=204)


@app.get("/notifications/{notification_id}")
def lookup(notification_id: UUID, inbox_only: bool = False) -> Receipt:
    receipt = repository.lookup(notification_id, inbox_only)
    if receipt is None:
        raise HTTPException(404, "Уведомление не найдено")
    return receipt
