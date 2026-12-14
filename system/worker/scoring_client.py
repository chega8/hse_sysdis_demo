import json
import os
import time
from urllib.request import Request, urlopen


def predict(user_id):
    request = Request(os.getenv("SCORING_URL", "http://scoring:8000/score"),
                      data=json.dumps({"user_id": user_id}).encode(), headers={"Content-Type": "application/json"})
    start = time.monotonic()
    with urlopen(request, timeout=3) as response:
        prediction = json.load(response)
    return prediction, round((time.monotonic() - start) * 1000)
