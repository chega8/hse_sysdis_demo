import asyncio
import hashlib
import json
import math
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.request import Request, urlopen

from delivery_order import DeliveryOrder
from pydantic import BaseModel, ConfigDict
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .metrics import measure_redis_call, seller_history, history_cache, score_source


class DeliveryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    delivery: DeliveryOrder


class DeliveryPrediction(BaseModel):
    score: float
    model_version: str
    feature_version: str
    features: dict[str, float | int]
    decision: Literal["approved", "check_shipment"]
    decision_threshold: float
    fallback_used: bool


@lru_cache(maxsize=32)
def contract(version):
    if not re.fullmatch(r"delivery-[0-9a-f]{20}", version):
        raise ValueError("Unexpected Olist model version")
    path = Path(os.environ["OLIST_MODEL_DIRECTORY"]) / version / "manifest.json"
    manifest = json.loads(path.read_text())
    if manifest["version"] != version or manifest["feature_version"] != "delivery-v1":
        raise ValueError("Unsupported Olist model contract")
    threshold = float(manifest["decision_threshold"])
    if not 0 <= threshold <= 1:
        raise ValueError("Invalid decision threshold")
    return manifest["features"], threshold


def infer(features):
    url = os.environ["MLSERVER_URL"] + "/v2/models/olist"
    names = list(features)  # delivery-v1 vector order, checked against the responding version
    payload = {"inputs": [{"name": "features", "datatype": "FP64", "shape": [1, len(names)],
                           "data": [features[name] for name in names]}],
               "outputs": [{"name": "predict_proba"}]}
    request = Request(f"{url}/infer", data=json.dumps(payload).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=1) as response:
        result = json.load(response)
    version = result["model_version"]
    expected, threshold = contract(version)
    if names != expected:
        raise ValueError("Olist feature order mismatch")
    output, = result["outputs"]
    if output["name"] != "predict_proba" or output["shape"] != [1, 2]:
        raise ValueError("Unexpected MLServer prediction")
    score = float(output["data"][1])
    if not math.isfinite(score) or not 0 <= score <= 1:
        raise ValueError("Invalid probability")
    return DeliveryPrediction(score=score, model_version=version, feature_version="delivery-v1",
                              features=features, decision_threshold=threshold,
                              decision="check_shipment" if score >= threshold else "approved",
                              fallback_used=False)


def active_version():
    """Read the deployed model version; it changes on deploy and rollback."""
    try:
        settings = json.loads(Path("/serving/olist/model-settings.json").read_text())
        version = settings["parameters"]["version"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return version if isinstance(version, str) and re.fullmatch(r"delivery-[0-9a-f]{20}", version) else None


async def predict_delivery(order: DeliveryOrder, store: Redis, cache: Redis, observe_features=None):
    day = order.purchased_at.date()
    key = f"delivery:v1:seller:{order.seller_id}:{day.isoformat()}"
    try:
        with measure_redis_call("cache_get"):
            async with asyncio.timeout(0.030):
                raw = await cache.get(key)
        source = "hit" if raw is not None else "miss"
    except (RedisError, OSError):
        raw, source = None, "bypass"
    history_cache.labels(source).inc()
    if raw is None:
        with measure_redis_call("get"):
            raw = await store.get(key)
        if raw is not None and source == "miss":
            try:
                with measure_redis_call("cache_set"):
                    async with asyncio.timeout(0.030):
                        await cache.set(key, raw, ex=300)
            except (RedisError, OSError):
                pass  # The feature store already supplied this prediction's history.
    seller_history.labels("found" if raw is not None else "missing").inc()
    history = json.loads(raw) if raw is not None else {"delivered_count": 0, "late_count": 0}
    count = history["delivered_count"]
    features = {"promised_days": (order.estimated_delivery_date - day).days,
                "same_state": int(order.seller_state == order.customer_state),
                "item_count": len(order.items),
                "items_value_brl": float(sum(i.price for i in order.items)),
                "freight_value_brl": float(sum(i.freight_value for i in order.items)),
                "seller_delivered_count": count,
                "seller_late_rate": history["late_count"] / count if count else 0.0}
    if observe_features:
        await observe_features({"key": key, "cache": source, "value": history if raw is not None else None, "features": features})
    version = active_version()
    score_key = None
    if version:
        fingerprint = hashlib.sha256(json.dumps(features, sort_keys=True, separators=(",", ":"),
                                            allow_nan=False).encode()).hexdigest()
        score_key = f"delivery:v1:score:{version}:{fingerprint}"
        try:
            with measure_redis_call("score_cache_get"):
                async with asyncio.timeout(0.030):
                    cached = await cache.get(score_key)
            if cached is not None:
                prediction = DeliveryPrediction.model_validate_json(cached)
                if prediction.model_version == version and prediction.features == features and active_version() == version:
                    prediction.fallback_used = raw is None
                    score_source.labels("cache").inc()
                    return prediction
        except (RedisError, OSError, ValueError):
            pass
    prediction = await asyncio.to_thread(infer, features)
    prediction.fallback_used = raw is None
    score_source.labels("model").inc()
    if score_key and prediction.model_version == version:
        try:
            with measure_redis_call("score_cache_set"):
                async with asyncio.timeout(0.030):
                    await cache.set(score_key, prediction.model_dump_json(), ex=300)
        except (RedisError, OSError):
            pass
    return prediction
