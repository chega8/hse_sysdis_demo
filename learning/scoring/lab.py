import json
import os
import signal
from urllib.error import URLError
from urllib.request import Request, urlopen

from fastapi import BackgroundTasks, HTTPException
from fastapi.responses import FileResponse
from score_engine.models import User
from scoring import app, local, service


@app.get("/lab", include_in_schema=False)
def lab():
    return FileResponse("/lesson/index.html")


@app.post("/lab/redis")
async def redis_only(user: User):
    return await service.profile_prediction(user.user_id, use_local=False)


@app.post("/lab/clear-local")
async def clear_local():
    local.clear()
    return {"cleared": True}


@app.post("/lab/restart-process")
def restart_process(tasks: BackgroundTasks):
    if os.getenv("REPLICA") != "B":
        raise HTTPException(409, "Для опыта выделена реплика B")
    tasks.add_task(os.kill, os.getpid(), signal.SIGTERM)
    return {"restarting": "B"}


def call_b(path, payload):
    request = Request("http://scoring-b:8000/" + path, data=json.dumps(payload).encode(),
                      headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=3) as response:
            return json.load(response)
    except (URLError, TimeoutError, ConnectionError) as error:
        raise HTTPException(503, "Реплика B пока недоступна. Повтори чтение через секунду.") from error


@app.post("/lab/read-b")
def read_b(user: User):
    return call_b("score", user.model_dump())


@app.post("/lab/restart-b")
def restart_b(user: User):
    return call_b("lab/restart-process", {})
