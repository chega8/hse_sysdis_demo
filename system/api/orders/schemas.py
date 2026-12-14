from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator

from .delivery import DeliveryOrder


class NewOrder(BaseModel):
    model_config = ConfigDict(extra="forbid")
    user_id: str = Field(min_length=1)
    payload: dict[str, JsonValue]


    @field_validator("payload")
    @classmethod
    def validate_delivery(cls, payload):
        if set(payload) != {"delivery"}:
            raise ValueError("payload must contain only delivery")
        DeliveryOrder.model_validate(payload["delivery"])
        return payload


class AcceptedOrder(BaseModel):
    order_id: UUID


class OrderStatus(AcceptedOrder):
    status: str
