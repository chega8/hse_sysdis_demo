from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class Notification(BaseModel):
    model_config = ConfigDict(extra="forbid")
    notification_id: UUID
    order_id: UUID
    decision: Literal["approved", "rejected"]


class Receipt(Notification):
    accepted_at: str
