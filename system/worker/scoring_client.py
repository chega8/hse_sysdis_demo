import json
import os
import time
from urllib.request import Request, urlopen


def predict(payload, trace_event=None):
    body = {"delivery": payload["delivery"]}
    request = Request(os.getenv("SCORING_URL", "http://scoring:8000/score"),
                      data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    if trace_event:
        request.add_header("X-Viewer-Event", str(trace_event))
    start = time.monotonic()
    with urlopen(request, timeout=3) as response:
        prediction = json.load(response)
    return prediction, round((time.monotonic() - start) * 1000)
