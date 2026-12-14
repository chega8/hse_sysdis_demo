"""Generate single-seller orders using published seller/day examples from Olist."""
import random
from datetime import date, timedelta

from fastapi import APIRouter

router = APIRouter()
HISTORY = [
    ("8cbac7e12637ed9cffa18c7875207478", "2018-02-22"),
    ("2138ccb85b11a4ec1e37afbd1c8eda1f", "2017-02-17"),
    ("ceaec5548eefc6e23e6607c5435102e7", "2018-04-02"),
    ("406822777a0b9eb5c50e442dd4cd3ec5", "2018-01-22"),
]
STATES = ("SP", "RJ", "MG", "PR", "SC", "BA", "RS")


@router.get("/operator/example")
def delivery_example():
    seller, day = random.choice(HISTORY)
    origin = random.choice(STATES)
    item = {"price": random.randint(100, 80000) / 100, "freight_value": random.randint(0, 9000) / 100}
    return {"seller_id": seller, "purchased_at": day + "T12:00:00",
            "estimated_delivery_date": (date.fromisoformat(day) + timedelta(days=random.randint(1, 60))).isoformat(),
            "seller_state": origin, "customer_state": random.choice(STATES),
            "items": [item] * random.randint(1, 10)}
