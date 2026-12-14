from datetime import date, datetime
from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field


Money = Annotated[Decimal, Field(ge=0, decimal_places=2, max_digits=18)]
State = Annotated[str, Field(pattern=r"^[A-Z]{2}$")]


class DeliveryItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    price: Money
    freight_value: Money


class DeliveryOrder(BaseModel):
    """One seller per order. Dates use the local purchase calendar."""
    model_config = ConfigDict(extra="forbid")
    seller_id: str = Field(min_length=1)
    purchased_at: datetime
    estimated_delivery_date: date
    seller_state: State
    customer_state: State
    items: list[DeliveryItem] = Field(min_length=1)
