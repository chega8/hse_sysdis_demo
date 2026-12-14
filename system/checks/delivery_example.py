"""A fixed Olist order for local pipeline checks."""

ORDER = {
    "user_id": "olist-check",
    "payload": {
        "delivery": {
            "seller_id": "8cbac7e12637ed9cffa18c7875207478",
            "purchased_at": "2018-02-22T12:00:00",
            "estimated_delivery_date": "2018-02-25",
            "seller_state": "SP",
            "customer_state": "RJ",
            "items": [{"price": 85, "freight_value": 10}] * 2,
        }
    },
}
