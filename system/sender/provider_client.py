import json
import os
from urllib.request import Request, urlopen


def post_notification(body, headers=None):
    request = Request(os.getenv("PROVIDER_URL", "http://provider:8000/notifications"),
                      data=json.dumps(body).encode(), headers={"Content-Type": "application/json", **(headers or {})})
    with urlopen(request, timeout=7) as response:
        receipt = json.load(response)
        if not isinstance(receipt, dict) or any(receipt.get(k) != v for k, v in body.items()) or not receipt.get("accepted_at"):
            raise ValueError("Ответ провайдера не соответствует уведомлению")
        return {"receipt": receipt, "replayed": response.headers.get("Idempotency-Replayed") == "true"}
