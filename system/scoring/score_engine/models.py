from pydantic import BaseModel, ConfigDict, Field


class Features(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    paid_orders: int = Field(ge=0, le=2_147_483_647, description="Число оплаченных прошлых заказов")
    unpaid_orders: int = Field(ge=0, le=2_147_483_647, description="Число неоплаченных прошлых заказов")


class User(BaseModel):
    user_id: str = Field(min_length=1)


class Prediction(BaseModel):
    score: float
    model_version: str
    feature_version: str


class ProfilePrediction(Prediction):
    features: Features
    feature_source: str
    fallback_used: bool
    cache_status: str
    replica: str
    l1_remaining_s: float
