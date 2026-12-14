"""Small JSON models. The same evaluator serves offline evaluation and online requests."""

import hashlib
import math

from pydantic import BaseModel, ConfigDict, model_validator
from typing import Literal

from score_engine.models import Prediction


class Artifact(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    kind: Literal["baseline", "constant", "logistic"]
    feature_version: Literal["history-v1"] = "history-v1"
    weights: tuple[float, ...] = ()

    @model_validator(mode="after")
    def check_weights(self):
        size = {"baseline": 0, "constant": 1, "logistic": 3}[self.kind]
        if len(self.weights) != size or any(abs(w) > 100 for w in self.weights):
            raise ValueError("Некорректные веса модели")
        if self.kind == "constant" and not 0 <= self.weights[0] <= 1:
            raise ValueError("Скор должен быть от 0 до 1")
        return self

    def score(self, f):
        if self.kind == "baseline":
            return (f.unpaid_orders + 1) / (f.paid_orders + f.unpaid_orders + 10)
        if self.kind == "constant":
            return self.weights[0]
        bias, paid, unpaid = self.weights
        z = (
            bias
            + paid * math.log1p(f.paid_orders)
            + unpaid * math.log1p(f.unpaid_orders)
        )
        return 1 / (1 + math.exp(-max(-40, min(40, z))))


BASELINE = Artifact(kind="baseline")


def bucket(key):
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") % 100


def prediction(version, artifact, features):
    return Prediction(
        score=artifact.score(features),
        model_version=version,
        feature_version=artifact.feature_version,
    )


class Routing:
    def __init__(self, active=("baseline-v1", BASELINE), trial=None, mode=None):
        self.active, self.trial, self.mode = active, trial, mode

    def evaluate(self, features, user_id):
        served = prediction(*self.active, features)
        comparison = None
        if self.trial and self.mode == "shadow":
            comparison = prediction(*self.trial, features)
        if self.trial and self.mode == "canary" and bucket(user_id) < 10:
            served = prediction(*self.trial, features)
        return served, comparison
