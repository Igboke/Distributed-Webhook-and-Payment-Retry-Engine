"""ledger-service — downstream target 2, ``POST /credit-wallet``.

The second fan-out target. It has the same idempotency guard (``X-Idempotency-Key`` is
required; a cached successful response is replayed for repeats; failures are not cached)
and the same ``/chaos``, ``/chaos/reset``, ``/state``, and ``/health`` controls as
orders-service, but its effect is a wallet credit: it counts ``credits_applied`` and sums
``total_amount`` instead of counting fulfilled orders.

Its main job in the drills is to prove *independent* fan-out: when orders-service is
sabotaged, ledger-service still has exactly one attempt and one credit.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from tracer import TraceMiddleware, Tracer

SERVICE_NAME = "ledger-service"
ENDPOINT = "/credit-wallet"

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(SERVICE_NAME)

tracer = Tracer(SERVICE_NAME)


class ChaosUpdate(BaseModel):
    """Partial chaos update; at least one field is applied. Extra fields are ignored."""

    fail_next_n: int | None = Field(default=None, ge=0)
    error_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    latency_ms: float | None = Field(default=None, ge=0.0)


class State:
    """In-memory counters + idempotency cache, guarded by one asyncio lock.

    The lock is held across the request's chaos sleep and effect so two concurrent
    requests with the same key cannot both apply the effect, and chaos decisions are
    consumed in a deterministic order. At demo scale this is simpler and safer than
    per-key locks; throughput is not the point of these services.
    """

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.idempotency: dict[str, dict[str, Any]] = {}
        self.chaos: dict[str, int | float] = {"fail_next_n": 0, "error_rate": 0.0, "latency_ms": 0.0}
        self.effects: dict[str, int] = {"credits_applied": 0, "total_amount": 0}
        self.idempotent_replays = 0
        self.failed_requests = 0
        self.recent_references: list[str] = []

    def snapshot(self) -> dict[str, Any]:
        return {
            "service": SERVICE_NAME,
            "effects": dict(self.effects),
            "idempotency_keys": len(self.idempotency),
            "idempotent_replays": self.idempotent_replays,
            "failed_requests": self.failed_requests,
            "chaos": dict(self.chaos),
            "recent_references": list(self.recent_references[-20:]),
        }


state = State()


def _parse_payload(payload: Any) -> tuple[str, int]:
    """Extract a reference and an amount from either provider's webhook shape."""
    if not isinstance(payload, dict):
        return "", 0
    data = payload.get("data")
    data = data if isinstance(data, dict) else {}
    obj = data.get("object")
    obj = obj if isinstance(obj, dict) else {}
    reference = data.get("id") or data.get("reference") or obj.get("id") or payload.get("id") or ""
    amount = data.get("amount") or obj.get("amount") or payload.get("amount") or 0
    try:
        amount_int = int(amount)
    except (TypeError, ValueError):
        amount_int = 0
    return str(reference), amount_int


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    tracer.start()
    logger.info("%s ready (traced=%s)", SERVICE_NAME, tracer.traced_url or "disabled")
    yield
    tracer.close()
    logger.info("%s stopped", SERVICE_NAME)


app = FastAPI(title=SERVICE_NAME, lifespan=lifespan)
app.add_middleware(TraceMiddleware, service=SERVICE_NAME, tracer=tracer)


@app.post(ENDPOINT)
async def credit_wallet(request: Request) -> JSONResponse:
    key = (request.headers.get("x-idempotency-key") or "").strip()
    if not key:
        return JSONResponse({"error": "missing X-Idempotency-Key header"}, status_code=400)
    if len(key) > 200:
        return JSONResponse({"error": "X-Idempotency-Key is too long"}, status_code=400)

    raw = await request.body()
    try:
        payload = json.loads(raw.decode("utf-8")) if raw else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse({"error": "request body must be valid JSON"}, status_code=400)

    async with state.lock:
        cached = state.idempotency.get(key)
        if cached is not None:
            state.idempotent_replays += 1
            logger.info("idempotent replay key=%s", key)
            return JSONResponse(cached, status_code=200, headers={"X-Idempotency-Replayed": "true"})

        # Decide chaos first so fail_next_n is consumed exactly once per request.
        fail_kind = ""
        if state.chaos["fail_next_n"] > 0:
            state.chaos["fail_next_n"] -= 1
            fail_kind = "fail_next_n"
        elif random.random() < float(state.chaos["error_rate"]):
            fail_kind = "error_rate"

        latency_ms = float(state.chaos["latency_ms"])
        if latency_ms > 0:
            await asyncio.sleep(latency_ms / 1000.0)

        if fail_kind:
            state.failed_requests += 1
            status_code = 503 if fail_kind == "fail_next_n" else 500
            logger.warning("chaos failure kind=%s status=%d key=%s", fail_kind, status_code, key)
            # Failures are not cached: a retry must be allowed to do the work.
            return JSONResponse(
                {"error": f"chaos injected failure ({fail_kind})", "retryable": True},
                status_code=status_code,
            )

        reference, amount = _parse_payload(payload)
        state.effects["credits_applied"] += 1
        state.effects["total_amount"] += amount
        state.recent_references.append(reference)
        del state.recent_references[:-20]
        response = {
            "status": "ok",
            "service": SERVICE_NAME,
            "idempotency_key": key,
            "reference": reference,
            "amount": amount,
            "effect": "credit_wallet",
            "effects": dict(state.effects),
        }
        state.idempotency[key] = response
        logger.info("wallet credited key=%s reference=%s amount=%d", key, reference, amount)
        return JSONResponse(response, status_code=200)


@app.get("/chaos")
async def get_chaos() -> dict[str, int | float]:
    async with state.lock:
        return dict(state.chaos)


@app.post("/chaos")
async def set_chaos(update: ChaosUpdate) -> dict[str, int | float]:
    fields = update.model_dump(exclude_unset=True, exclude_none=True)
    async with state.lock:
        for name in ("fail_next_n", "error_rate", "latency_ms"):
            if name in fields:
                state.chaos[name] = fields[name]
        logger.info("chaos updated: %s", state.chaos)
        return dict(state.chaos)


@app.post("/chaos/reset")
async def reset_chaos() -> dict[str, int | float]:
    async with state.lock:
        state.chaos = {"fail_next_n": 0, "error_rate": 0.0, "latency_ms": 0.0}
        logger.info("chaos reset")
        return dict(state.chaos)


@app.get("/state")
async def get_state() -> dict[str, Any]:
    async with state.lock:
        return state.snapshot()


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": SERVICE_NAME}
