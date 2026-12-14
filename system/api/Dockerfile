FROM python:3.11-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN --mount=type=secret,id=pip_ca if [ -f /run/secrets/pip_ca ]; then export PIP_CERT=/run/secrets/pip_ca; fi && pip install --no-cache-dir -r requirements.txt
COPY main.py .
COPY orders ./orders
COPY orders/delivery.py /usr/local/lib/python3.11/site-packages/delivery_order.py
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
