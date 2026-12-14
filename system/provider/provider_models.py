from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator


class Notification(BaseModel):
    model_config = ConfigDict(extra="forbid")
    notification_id: UUID
    order_id: UUID
    decision: Literal["check_shipment"]
    message: str | None = Field(default=None, min_length=1, max_length=4000)
    seller_id: str | None = None

    @model_validator(mode="after")
    def require_recipient(self):
        if not self.seller_id:
            raise ValueError("A shipment check requires a seller_id")
        return self


class Receipt(Notification):
    accepted_at: str
