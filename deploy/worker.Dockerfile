FROM python:3.12-slim

WORKDIR /app

COPY sdk /app/sdk
COPY core /app/core
COPY worker /app/worker
RUN pip install --no-cache-dir -e /app/sdk -e /app/core -e /app/worker

ENV PYTHONUNBUFFERED=1
VOLUME ["/data"]
ENTRYPOINT ["python", "-m", "collector_worker"]
