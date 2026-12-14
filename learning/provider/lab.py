from fastapi.responses import FileResponse, JSONResponse
from provider import app


@app.get("/lab", include_in_schema=False)
def lab():
    return FileResponse("/lesson/index.html")


@app.middleware("http")
async def simulate_provider_error(request, call_next):
    code = request.headers.get("X-Lab-Response")
    if request.url.path == "/notifications" and request.method == "POST" and code in ("422", "503"):
        return JSONResponse({"detail": "Учебный сбой провайдера"}, status_code=int(code))
    return await call_next(request)
