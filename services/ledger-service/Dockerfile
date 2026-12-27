# syntax=docker/dockerfile:1
# Official Python base image, pinned by minor line; replace with a digest in production
# supply chains if you require bit-for-bit reproducibility.
FROM python:3.12-slim-bookworm

ARG VERSION=dev
ARG VCS_REF=unknown
LABEL org.opencontainers.image.title="webhook-engine-ledger-service" \
      org.opencontainers.image.description="FastAPI target with Redis+Postgres idempotency and chaos controls" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.source="https://github.com/Igboke/Distributed-Webhook-and-Payment-Retry-Engine"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py tracer.py ./

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin appuser
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD python3 -c "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--no-server-header"]
