from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class NewOrder(BaseModel):
    model_config = ConfigDict(extra="forbid")
    user_id: str = Field(min_length=1)
    payload: dict[str, JsonValue]


class AcceptedOrder(BaseModel):
    order_id: UUID


class OrderStatus(AcceptedOrder):
    status: str
