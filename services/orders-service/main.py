"""orders-service — downstream target 1, ``POST /fulfill-order``.

Production-shaped idempotency with **Redis as the shared coordination/cache layer** and
**PostgreSQL as the durable effect ledger**:

* ``X-Idempotency-Key`` is required (400 if missing or > 200 chars).
* A request first reserves the key in Redis with an atomic Lua ``HSET``/``PEXPIRE``
  (``in_progress`` + unique owner token). Completed responses are cached for
  ``IDEMPOTENCY_TTL_SECONDS`` and replayed across processes/restarts; a hash mismatch is
  rejected with 422. An in-progress duplicate gets a retryable 503 + ``Retry-After: 1``.
* The business effect and its stored response are written in **one PostgreSQL
  transaction** keyed by ``idempotency_key``. That makes the effect ledger the final
  arbiter: if Redis is flushed, restarted, or unavailable, the Postgres unique insert +
  stored response still prevents a second effect and the response is replayed (and
  repopulated into Redis when possible).
* **Failures are never cached.** Chaos failures roll the transaction back and release the
  Redis reservation, so a retry after a 5xx does real work.
* **Deterministic chaos** (``POST /chaos``): ``fail_next_n`` (503 for the next N new
  keys), ``error_rate`` (0..1 → 500), ``latency_ms``. Chaos settings are per process and
  reset on restart; they are a test control surface, not business state.
* **Telemetry:** one child span per request via ``tracer.TraceMiddleware`` (Traced
  contract plus W3C ``traceparent`` support), and Prometheus metrics on ``GET /metrics``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError
from tracer import TraceMiddleware, Tracer

SERVICE_NAME = "orders-service"
ENDPOINT = "/fulfill-order"
SCHEMA = "orders"
EFFECT_TABLE = f"{SCHEMA}.orders"
EFFECT_COUNTER = "orders_processed"
EFFECT_KIND = "fulfill_order"
REDIS_PREFIX = "webhook-engine:orders:idem:"

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(SERVICE_NAME)

tracer = Tracer(SERVICE_NAME)

# Prometheus metrics (default registry, one process per container).
REQUEST_COUNT = Counter(
    "target_requests_total", "HTTP requests handled by the target service",
    ["service", "route", "status"],
)
REQUEST_LATENCY = Histogram(
    "target_request_duration_seconds", "HTTP request latency in seconds",
    ["service", "route"],
)
IDEMPOTENCY_REPLAYS = Counter(
    "target_idempotency_replays_total", "Idempotent responses replayed",
    ["service", "store"],
)
IDEMPOTENCY_CONFLICTS = Counter(
    "target_idempotency_conflicts_total", "Idempotency key reused with a different payload",
    ["service"],
)
IDEMPOTENCY_FALLBACKS = Counter(
    "target_idempotency_fallbacks_total", "Requests served with Postgres-only fallback",
    ["service"],
)
CHAOS_FAILURES = Counter(
    "target_chaos_failures_total", "Chaos-injected failures",
    ["service"],
)
EFFECTS_TOTAL = Counter(
    "target_effects_total", "Business effects durably applied (new idempotency keys)",
    ["service"],
)
REDIS_UP = Gauge(
    "target_redis_up", "Whether the shared Redis idempotency layer is reachable",
    ["service"],
)

INIT_STATEMENTS = [
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"""
    CREATE TABLE IF NOT EXISTS {EFFECT_TABLE} (
        idempotency_key TEXT PRIMARY KEY,
        request_hash    CHAR(64) NOT NULL,
        reference       TEXT NOT NULL,
        amount          BIGINT NOT NULL,
        response_body   JSONB NOT NULL,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    f"CREATE INDEX IF NOT EXISTS {SCHEMA}_orders_created_at_idx "
    f"ON {EFFECT_TABLE} (created_at DESC)",
]

# Atomic reservation/cache lookup. Returns one of:
#   acquired | replay <status> <body> | conflict | in_progress
_RESERVE_SCRIPT = """
local current = redis.call('HMGET', KEYS[1], 'state', 'request_hash', 'token', 'status_code', 'response')
if not current[1] then
  redis.call('HSET', KEYS[1],
    'state', 'in_progress',
    'request_hash', ARGV[1],
    'token', ARGV[2],
    'created_at', ARGV[3])
  redis.call('PEXPIRE', KEYS[1], ARGV[4])
  return {'acquired'}
end
if current[2] ~= ARGV[1] then
  return {'conflict'}
end
if current[1] == 'done' then
  return {'replay', current[4] or '200', current[5] or '{}'}
end
return {'in_progress'}
"""

# Only the owner token may turn an in-progress reservation into a cached response.
_COMPLETE_SCRIPT = """
if redis.call('HGET', KEYS[1], 'state') == 'in_progress'
   and redis.call('HGET', KEYS[1], 'token') == ARGV[1] then
  redis.call('HSET', KEYS[1],
    'state', 'done',
    'status_code', ARGV[2],
    'response', ARGV[3])
  redis.call('HDEL', KEYS[1], 'token')
  redis.call('EXPIRE', KEYS[1], ARGV[4])
  return 1
end
return 0
"""

# Release only our own reservation so a failed attempt is never cached.
_RELEASE_SCRIPT = """
if redis.call('HGET', KEYS[1], 'state') == 'in_progress'
   and redis.call('HGET', KEYS[1], 'token') == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class ChaosUpdate(BaseModel):
    """Partial chaos update; at least one field is applied. Extra fields are ignored."""

    fail_next_n: int | None = Field(default=None, ge=0)
    error_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    latency_ms: float | None = Field(default=None, ge=0.0)


class _ChaosFailure(Exception):
    """Raised inside the DB transaction so a chaos failure rolls everything back."""

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


class State:
    """Process-local observability counters plus chaos controls. Durable state is in PG/Redis."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.chaos: dict[str, int | float] = {
            "fail_next_n": 0,
            "error_rate": 0.0,
            "latency_ms": 0.0,
        }
        self.idempotent_replays = 0
        self.failed_requests = 0


class IdempotencyCoordinator:
    """Redis reservation/cache front for the durable Postgres effect ledger.

    Every Redis operation is best-effort: on a Redis outage the service falls back to
    Postgres, which still deduplicates effects via its primary key and stored response.
    """

    def __init__(self, redis_url: str, ttl_seconds: int, lock_ttl_ms: int) -> None:
        self.redis: Redis | None = None
        self.redis_url = redis_url
        self.ttl_seconds = max(1, ttl_seconds)
        self.lock_ttl_ms = max(1000, lock_ttl_ms)
        self.redis_ok = False

    async def connect(self) -> None:
        if not self.redis_url:
            logger.warning("REDIS_URL is empty; using Postgres-only idempotency fallback")
            REDIS_UP.labels(SERVICE_NAME).set(0)
            return
        self.redis = Redis.from_url(
            self.redis_url,
            decode_responses=True,
            socket_connect_timeout=1.0,
            socket_timeout=1.0,
            health_check_interval=30,
        )
        await self._ping()

    async def _ping(self) -> bool:
        if self.redis is None:
            self.redis_ok = False
        else:
            try:
                await self.redis.ping()
                self.redis_ok = True
            except RedisError as exc:
                self.redis_ok = False
                logger.warning("redis unreachable; using Postgres fallback: %s", exc)
        REDIS_UP.labels(SERVICE_NAME).set(1 if self.redis_ok else 0)
        return self.redis_ok

    async def close(self) -> None:
        if self.redis is not None:
            try:
                await self.redis.aclose()
            except RedisError:
                pass
        self.redis = None
        self.redis_ok = False
        REDIS_UP.labels(SERVICE_NAME).set(0)

    def _key(self, key: str) -> str:
        return f"{REDIS_PREFIX}{key}"

    async def reserve(self, key: str, request_hash: str, token: str) -> tuple[str, dict[str, Any] | None]:
        """Reserve or look up an idempotency key.

        Returns ``(outcome, cached)`` where outcome is one of ``acquired_redis``,
        ``acquired_fallback``, ``replay``, ``conflict`` or ``in_progress``.
        """
        if self.redis is None or not self.redis_ok:
            await self._ping()
        if self.redis is None or not self.redis_ok:
            return "acquired_fallback", None
        try:
            result = await self.redis.eval(
                _RESERVE_SCRIPT,
                1,
                self._key(key),
                request_hash,
                token,
                str(int(time.time())),
                str(self.lock_ttl_ms),
            )
        except RedisError as exc:
            self.redis_ok = False
            REDIS_UP.labels(SERVICE_NAME).set(0)
            logger.warning("redis reserve failed; falling back to Postgres: %s", exc)
            return "acquired_fallback", None
        self.redis_ok = True
        REDIS_UP.labels(SERVICE_NAME).set(1)
        kind = str(result[0]) if result else "in_progress"
        if kind == "acquired":
            return "acquired_redis", None
        if kind == "conflict":
            return "conflict", None
        if kind == "replay":
            try:
                body = json.loads(result[2])
            except (IndexError, TypeError, json.JSONDecodeError):
                logger.warning("redis cached response for key=%s is corrupt", key)
                return "in_progress", None
            return "replay", {"status_code": int(result[1]), "body": body}
        return "in_progress", None

    async def complete(self, key: str, token: str, response_body: Any) -> None:
        if self.redis is None or not self.redis_ok:
            return
        try:
            await self.redis.eval(
                _COMPLETE_SCRIPT,
                1,
                self._key(key),
                token,
                "200",
                json.dumps(response_body, separators=(",", ":")),
                str(self.ttl_seconds),
            )
        except RedisError as exc:
            self.redis_ok = False
            REDIS_UP.labels(SERVICE_NAME).set(0)
            logger.warning("redis complete failed (Postgres remains authoritative): %s", exc)

    async def release(self, key: str, token: str) -> None:
        if self.redis is None or not self.redis_ok:
            return
        try:
            await self.redis.eval(_RELEASE_SCRIPT, 1, self._key(key), token)
        except RedisError as exc:
            logger.warning("redis release failed (reservation will expire): %s", exc)

    async def healthy(self) -> bool:
        return await self._ping()


state = State()
pool: AsyncConnectionPool | None = None
idempotency: IdempotencyCoordinator | None = None


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        logger.warning("invalid %s=%r; using %d", name, raw, default)
        return default


def _parse_payload(payload: Any) -> tuple[str, int]:
    """Extract a reference and an amount from either provider's webhook shape."""
    if not isinstance(payload, dict):
        return "", 0
    data = payload.get("data")
    data = data if isinstance(data, dict) else {}
    obj = data.get("object")
    obj = obj if isinstance(obj, dict) else {}
    reference = (
        data.get("id") or data.get("reference") or obj.get("id") or payload.get("id") or ""
    )
    amount = data.get("amount") or obj.get("amount") or payload.get("amount") or 0
    try:
        amount_int = int(amount)
    except (TypeError, ValueError):
        amount_int = 0
    return str(reference), amount_int


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    global pool, idempotency
    dsn = os.getenv("DATABASE_URL", "").strip()
    if not dsn:
        raise RuntimeError("DATABASE_URL is required for durable idempotency storage")
    max_size = max(1, int(os.getenv("TARGET_DB_POOL_MAX", "10")))
    pool = AsyncConnectionPool(
        conninfo=dsn,
        min_size=1,
        max_size=max_size,
        open=False,
        kwargs={"row_factory": dict_row},
    )
    await pool.open(wait=True, timeout=10.0)
    async with pool.connection() as conn:
        for statement in INIT_STATEMENTS:
            await conn.execute(statement)
        await conn.commit()

    idempotency = IdempotencyCoordinator(
        redis_url=os.getenv("REDIS_URL", "redis://webhook-redis:6379/0").strip(),
        ttl_seconds=_env_int("IDEMPOTENCY_TTL_SECONDS", 86400),
        lock_ttl_ms=_env_int("IDEMPOTENCY_LOCK_TTL_MS", 30000, minimum=1000),
    )
    await idempotency.connect()
    tracer.start()
    logger.info(
        "%s ready (traced=%s, idempotency=redis+postgres, redis=%s)",
        SERVICE_NAME,
        tracer.traced_url or "disabled",
        "ok" if idempotency.redis_ok else "fallback",
    )
    try:
        yield
    finally:
        tracer.close()
        await idempotency.close()
        await pool.close()
        pool = None
        idempotency = None
        logger.info("%s stopped", SERVICE_NAME)


app = FastAPI(title=SERVICE_NAME, lifespan=lifespan)
app.add_middleware(TraceMiddleware, service=SERVICE_NAME, tracer=tracer)


def _record_request(status_code: int, started: float) -> None:
    REQUEST_COUNT.labels(SERVICE_NAME, ENDPOINT, str(status_code)).inc()
    REQUEST_LATENCY.labels(SERVICE_NAME, ENDPOINT).observe(time.perf_counter() - started)


def _bad_request(message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status_code=400)


async def _decide_chaos() -> tuple[str, float]:
    """Consume one chaos decision. Called only for a new (non-replayed) key."""
    async with state.lock:
        fail_kind = ""
        if state.chaos["fail_next_n"] > 0:
            state.chaos["fail_next_n"] -= 1
            fail_kind = "fail_next_n"
        elif random.random() < float(state.chaos["error_rate"]):
            fail_kind = "error_rate"
        latency_ms = float(state.chaos["latency_ms"])
    return fail_kind, latency_ms


async def _perform_effect(
    key: str, request_hash: str, reference: str, amount: int
) -> tuple[str, dict[str, Any], dict[str, str]]:
    """Run the transactional effect ledger.

    Returns ``(outcome, response_body, headers)`` where outcome is ``created`` or
    ``replayed``. Raises ``_ChaosFailure`` (transaction rolled back) or lets DB errors
    propagate.
    """
    if pool is None:
        raise RuntimeError("postgres pool is not ready")
    async with pool.connection() as conn:
        async with conn.transaction():
            # 1. Reserve the effect key atomically. A concurrent transaction with the
            #    same key blocks here until the winner commits or rolls back.
            cur = await conn.execute(
                f"""
                INSERT INTO {EFFECT_TABLE}
                    (idempotency_key, request_hash, reference, amount, response_body)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING idempotency_key
                """,
                (key, request_hash, reference, amount, Jsonb({})),
            )
            inserted = await cur.fetchone()

            if inserted is None:
                cur = await conn.execute(
                    f"""
                    SELECT request_hash, response_body
                    FROM {EFFECT_TABLE}
                    WHERE idempotency_key = %s
                    """,
                    (key,),
                )
                existing = await cur.fetchone()
                if existing is None:
                    # The competing transaction rolled back between our insert and
                    # select; ask the caller to retry (nothing was cached or applied).
                    return (
                        "busy",
                        {"error": "idempotency key contention; retry", "retryable": True},
                        {},
                    )
                if str(existing["request_hash"]).strip() != request_hash:
                    return (
                        "conflict",
                        {"error": "idempotency key reused with different payload"},
                        {},
                    )
                stored = existing["response_body"]
                if not isinstance(stored, dict) or stored.get("status") != "ok":
                    return (
                        "busy",
                        {"error": "idempotency key is being processed; retry", "retryable": True},
                        {},
                    )
                return "replayed", stored, {}

            # 2. New key: chaos runs only inside the winning transaction, so replays do
            #    not consume fail_next_n and a chaos failure rolls the effect back.
            fail_kind, latency_ms = await _decide_chaos()
            if latency_ms > 0:
                await asyncio.sleep(latency_ms / 1000.0)
            if fail_kind:
                raise _ChaosFailure(fail_kind)

            cur = await conn.execute(f"SELECT count(*)::bigint AS count FROM {EFFECT_TABLE}")
            row = await cur.fetchone()
            response_body = {
                "status": "ok",
                "service": SERVICE_NAME,
                "idempotency_key": key,
                "reference": reference,
                "amount": amount,
                "effects": {EFFECT_COUNTER: int(row["count"])},
            }
            await conn.execute(
                f"UPDATE {EFFECT_TABLE} SET response_body = %s WHERE idempotency_key = %s",
                (Jsonb(response_body), key),
            )
            EFFECTS_TOTAL.labels(SERVICE_NAME).inc()
            logger.info("order fulfilled key=%s reference=%s", key, reference)
            return "created", response_body, {}


async def _handle_order(request: Request) -> JSONResponse:
    key = (request.headers.get("x-idempotency-key") or "").strip()
    if not key:
        return _bad_request("missing X-Idempotency-Key header")
    if len(key) > 200:
        return _bad_request("X-Idempotency-Key is too long")

    raw = await request.body()
    try:
        payload = json.loads(raw.decode("utf-8")) if raw else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _bad_request("request body must be valid JSON")

    request_hash = hashlib.sha256(raw).hexdigest()
    reference, amount = _parse_payload(payload)
    if pool is None or idempotency is None:
        return JSONResponse(
            {"error": "idempotency store not ready", "retryable": True}, status_code=503
        )

    token = uuid.uuid4().hex
    outcome, cached = await idempotency.reserve(key, request_hash, token)
    if outcome == "replay" and cached is not None:
        async with state.lock:
            state.idempotent_replays += 1
        IDEMPOTENCY_REPLAYS.labels(SERVICE_NAME, "redis").inc()
        logger.info("idempotent replay (redis) key=%s", key)
        return JSONResponse(
            cached["body"],
            status_code=int(cached["status_code"]),
            headers={
                "X-Idempotency-Replayed": "true",
                "X-Idempotency-Store": "redis",
            },
        )
    if outcome == "conflict":
        IDEMPOTENCY_CONFLICTS.labels(SERVICE_NAME).inc()
        return JSONResponse(
            {"error": "idempotency key reused with different payload"}, status_code=422
        )
    if outcome == "in_progress":
        return JSONResponse(
            {"error": "request with this idempotency key is in progress", "retryable": True},
            status_code=503,
            headers={"Retry-After": "1"},
        )

    via_redis = outcome == "acquired_redis"
    if outcome == "acquired_fallback":
        IDEMPOTENCY_FALLBACKS.labels(SERVICE_NAME).inc()

    try:
        result, body, _ = await _perform_effect(key, request_hash, reference, amount)
    except _ChaosFailure as exc:
        if via_redis:
            await idempotency.release(key, token)
        async with state.lock:
            state.failed_requests += 1
        CHAOS_FAILURES.labels(SERVICE_NAME).inc()
        status_code = 503 if exc.kind == "fail_next_n" else 500
        logger.warning("chaos failure kind=%s status=%d key=%s", exc.kind, status_code, key)
        # Failures are never cached: transaction rolled back and reservation released.
        # No Retry-After here: chaos failures exercise the engine's exponential backoff.
        return JSONResponse(
            {"error": f"chaos injected failure ({exc.kind})", "retryable": True},
            status_code=status_code,
        )
    except Exception:  # noqa: BLE001 - durable store outage is retryable, never cached
        if via_redis:
            await idempotency.release(key, token)
        logger.exception("idempotency store error key=%s", key)
        return JSONResponse(
            {"error": "idempotency store unavailable", "retryable": True},
            status_code=503,
            headers={"Retry-After": "1"},
        )

    if result == "conflict":
        if via_redis:
            await idempotency.release(key, token)
        IDEMPOTENCY_CONFLICTS.labels(SERVICE_NAME).inc()
        return JSONResponse(body, status_code=422)
    if result == "busy":
        if via_redis:
            await idempotency.release(key, token)
        return JSONResponse(body, status_code=503, headers={"Retry-After": "1"})

    if result == "replayed":
        async with state.lock:
            state.idempotent_replays += 1
        IDEMPOTENCY_REPLAYS.labels(SERVICE_NAME, "postgres").inc()
        logger.info("idempotent replay (postgres) key=%s", key)
        if via_redis:
            await idempotency.complete(key, token, body)
        return JSONResponse(
            body,
            status_code=200,
            headers={"X-Idempotency-Replayed": "true", "X-Idempotency-Store": "postgres"},
        )

    # Newly created effect: publish the cached response to Redis (if available).
    if via_redis:
        await idempotency.complete(key, token, body)
    headers = {"X-Idempotency-Store": "redis"} if via_redis else {"X-Idempotency-Store": "postgres"}
    return JSONResponse(body, status_code=200, headers=headers)


@app.post(ENDPOINT)
async def fulfill_order(request: Request) -> JSONResponse:
    started = time.perf_counter()
    response = await _handle_order(request)
    _record_request(response.status_code, started)
    return response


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
async def get_state() -> Any:
    if pool is None or idempotency is None:
        return JSONResponse({"error": "idempotency store not ready"}, status_code=503)
    async with pool.connection() as conn:
        cur = await conn.execute(
            f"SELECT count(*)::bigint AS count, "
            f"COALESCE(SUM(amount), 0)::bigint AS total_amount FROM {EFFECT_TABLE}"
        )
        effect_row = await cur.fetchone()
        cur = await conn.execute(
            f"""
            SELECT reference FROM {EFFECT_TABLE}
            ORDER BY created_at DESC, idempotency_key DESC
            LIMIT 20
            """
        )
        refs = [row["reference"] for row in await cur.fetchall()]
    redis_ok = await idempotency.healthy()
    async with state.lock:
        chaos = dict(state.chaos)
        replays = state.idempotent_replays
        failed = state.failed_requests
    return {
        "service": SERVICE_NAME,
        "effects": {EFFECT_COUNTER: int(effect_row["count"])},
        "idempotency_keys": int(effect_row["count"]),
        "idempotency_store": "redis+postgres",
        "redis": "ok" if redis_ok else "degraded",
        "idempotent_replays": replays,
        "failed_requests": failed,
        "chaos": chaos,
        "recent_references": list(reversed(refs)),
    }


@app.get("/health")
async def health() -> JSONResponse:
    if pool is None or idempotency is None:
        return JSONResponse({"status": "degraded", "service": SERVICE_NAME}, status_code=503)
    try:
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")
    except Exception:  # noqa: BLE001
        return JSONResponse({"status": "degraded", "service": SERVICE_NAME}, status_code=503)
    redis_ok = await idempotency.healthy()
    # Redis is an accelerant/coordination layer; Postgres fallback keeps the service
    # correct, so readiness only requires Postgres and reports Redis state explicitly.
    return JSONResponse(
        {
            "status": "ok",
            "service": SERVICE_NAME,
            "postgres": "ok",
            "redis": "ok" if redis_ok else "degraded",
        },
        status_code=200,
    )


@app.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
