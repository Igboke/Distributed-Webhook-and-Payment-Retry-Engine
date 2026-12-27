"""Integration tests for orders-service Redis+Postgres idempotency.

Requires TEST_DATABASE_URL (or DATABASE_URL) pointing at a disposable PostgreSQL and
TEST_REDIS_URL (or REDIS_URL) pointing at a disposable Redis. ``make test-python`` starts
both containers. Tests drop/recreate only the ``orders`` schema and flush Redis DB 0.
"""

from __future__ import annotations

import json
import os
import threading

import psycopg
import pytest
import redis as sync_redis
from fastapi.testclient import TestClient

# Must be set before importing main: tracer = Tracer(...) reads TRACED_URL at import time.
os.environ["TRACED_URL"] = ""
os.environ["DATABASE_URL"] = os.environ.get("TEST_DATABASE_URL") or os.environ.get(
    "DATABASE_URL", "postgres://webhook:webhook@127.0.0.1:55433/webhook?sslmode=disable"
)
os.environ["REDIS_URL"] = os.environ.get("TEST_REDIS_URL") or os.environ.get(
    "REDIS_URL", "redis://127.0.0.1:56379/0"
)

import main as svc  # noqa: E402

PAYLOAD = {
    "event": "charge.success",
    "data": {"id": 302961, "reference": "ref_orders_test", "amount": 250000},
}
BODY = json.dumps(PAYLOAD, separators=(",", ":"))


def _redis() -> sync_redis.Redis:
    return sync_redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


def _reset() -> None:
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS orders CASCADE")
    _redis().flushdb()


@pytest.fixture()
def client():
    _reset()
    svc.state.chaos = {"fail_next_n": 0, "error_rate": 0.0, "latency_ms": 0.0}
    svc.state.idempotent_replays = 0
    svc.state.failed_requests = 0
    with TestClient(svc.app) as test_client:
        yield test_client
    _redis().flushdb()


def post(client: TestClient, key: str, body: str = BODY):
    return client.post(
        "/fulfill-order",
        content=body,
        headers={"X-Idempotency-Key": key, "Content-Type": "application/json"},
    )


def state(client: TestClient) -> dict:
    response = client.get("/state")
    assert response.status_code == 200, response.text
    return response.json()


def test_requires_idempotency_key_and_valid_json(client):
    assert client.post("/fulfill-order", content=BODY).status_code == 400
    response = client.post(
        "/fulfill-order", content=BODY, headers={"X-Idempotency-Key": "x" * 201}
    )
    assert response.status_code == 400
    invalid = client.post(
        "/fulfill-order",
        content="{not-json",
        headers={"X-Idempotency-Key": "bad-json"},
    )
    assert invalid.status_code == 400
    assert state(client)["effects"]["orders_processed"] == 0


def test_success_cached_in_redis_and_replayed_after_process_restart():
    _reset()
    svc.state.chaos = {"fail_next_n": 0, "error_rate": 0.0, "latency_ms": 0.0}
    with TestClient(svc.app) as first_process:
        first = post(first_process, "key-restart")
        assert first.status_code == 200, first.text
        assert first.headers["X-Idempotency-Store"] == "redis"
        assert "X-Idempotency-Replayed" not in first.headers
        body = first.json()
        assert body["effects"]["orders_processed"] == 1
        assert body["status"] == "ok"

        again = post(first_process, "key-restart")
        assert again.status_code == 200
        assert again.headers["X-Idempotency-Replayed"] == "true"
        assert again.headers["X-Idempotency-Store"] == "redis"
        assert again.json() == body

    # New app lifespan = simulated process restart. Redis survives; no effect is re-applied.
    with TestClient(svc.app) as second_process:
        replay = post(second_process, "key-restart")
        assert replay.status_code == 200
        assert replay.headers["X-Idempotency-Replayed"] == "true"
        assert replay.headers["X-Idempotency-Store"] == "redis"
        assert replay.json() == body
        assert state(second_process)["effects"]["orders_processed"] == 1
        ttl = _redis().ttl("webhook-engine:orders:idem:key-restart")
        assert 86000 <= ttl <= 86400

    _redis().flushdb()


def test_same_key_different_payload_is_422_without_second_effect(client):
    first = post(client, "key-conflict", BODY)
    assert first.status_code == 200
    changed = json.dumps({**PAYLOAD, "data": {**PAYLOAD["data"], "amount": 999}})
    conflict = post(client, "key-conflict", changed)
    assert conflict.status_code == 422
    assert conflict.json() == {"error": "idempotency key reused with different payload"}
    assert state(client)["effects"]["orders_processed"] == 1


def test_redis_flush_falls_back_to_postgres_ledger_and_repopulates_cache(client):
    first = post(client, "key-flush")
    assert first.status_code == 200
    body = first.json()
    _redis().flushdb()  # simulate Redis restart / data loss

    replay = post(client, "key-flush")
    assert replay.status_code == 200
    assert replay.headers["X-Idempotency-Replayed"] == "true"
    assert replay.headers["X-Idempotency-Store"] == "postgres"
    assert replay.json() == body
    assert state(client)["effects"]["orders_processed"] == 1
    cached = _redis().hgetall("webhook-engine:orders:idem:key-flush")
    assert cached["state"] == "done"
    assert cached["response"]


def test_redis_unavailable_uses_postgres_fallback(client):
    original = svc.idempotency.redis
    svc.idempotency.redis = None  # simulate Redis outage after startup
    try:
        first = post(client, "key-redis-down")
        assert first.status_code == 200, first.text
        assert first.headers["X-Idempotency-Store"] == "postgres"
        body = first.json()
        assert body["effects"]["orders_processed"] == 1

        replay = post(client, "key-redis-down")
        assert replay.status_code == 200
        assert replay.headers["X-Idempotency-Replayed"] == "true"
        assert replay.headers["X-Idempotency-Store"] == "postgres"
        assert replay.json() == body
        assert state(client)["effects"]["orders_processed"] == 1
    finally:
        svc.idempotency.redis = original


def test_chaos_failure_rolls_back_and_releases_redis_reservation(client):
    assert client.post("/chaos", json={"fail_next_n": 1}).status_code == 200
    failed = post(client, "key-chaos")
    assert failed.status_code == 503
    assert "retryable" in failed.json()
    assert _redis().exists("webhook-engine:orders:idem:key-chaos") == 0
    assert state(client)["effects"]["orders_processed"] == 0

    retried = post(client, "key-chaos")
    assert retried.status_code == 200
    assert retried.headers["X-Idempotency-Store"] == "redis"
    assert retried.json()["effects"]["orders_processed"] == 1
    assert state(client)["effects"]["orders_processed"] == 1


def test_replay_does_not_consume_chaos(client):
    first = post(client, "key-replay-chaos")
    assert first.status_code == 200
    client.post("/chaos", json={"fail_next_n": 1})
    replay = post(client, "key-replay-chaos")
    assert replay.status_code == 200
    assert replay.headers["X-Idempotency-Replayed"] == "true"
    assert client.get("/chaos").json()["fail_next_n"] == 1
    assert post(client, "key-new-chaos").status_code == 503


def test_concurrent_same_key_applies_effect_once(client):
    results: list[tuple[int, dict[str, str], str]] = []
    lock = threading.Lock()

    def call() -> None:
        response = post(client, "key-concurrent")
        with lock:
            results.append((response.status_code, dict(response.headers), response.text))

    threads = [threading.Thread(target=call) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)

    assert len(results) == 8
    statuses = [item[0] for item in results]
    assert all(status in (200, 503) for status in statuses), statuses
    assert any(status == 200 for status in statuses)
    # Every 503 is the explicit in-progress retryable response, never a 500/422.
    for status, headers, text in results:
        if status == 503:
            assert headers.get("retry-after") == "1"
            assert json.loads(text)["retryable"] is True
        else:
            assert json.loads(text)["effects"]["orders_processed"] == 1
    assert state(client)["effects"]["orders_processed"] == 1
    # Any caller that saw 503 can retry and gets the cached response.
    final = post(client, "key-concurrent")
    assert final.status_code == 200
    assert final.json()["effects"]["orders_processed"] == 1


def test_trace_middleware_uses_traceparent_fallback_and_prefers_brief_headers():
    import asyncio

    from tracer import TraceMiddleware

    class CaptureTracer:
        def __init__(self) -> None:
            self.spans: list[dict] = []

        def record(self, span: dict) -> None:
            self.spans.append(span)

    async def ok_app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    async def noop_send(message):
        return None

    async def invoke(headers: dict[str, str]) -> dict:
        tracer = CaptureTracer()
        middleware = TraceMiddleware(ok_app, service="orders-service", tracer=tracer)
        scope = {
            "type": "http",
            "method": "POST",
            "path": "/fulfill-order",
            "headers": [(k.encode(), v.encode()) for k, v in headers.items()],
        }
        await middleware(scope, None, noop_send)
        return tracer.spans[0]

    tid = "4bf92f3577b34da6a3ce929d0e0e4736"
    sid = "00f067aa0ba902b7"
    w3c_span = asyncio.run(invoke({"traceparent": f"00-{tid}-{sid}-01"}))
    assert w3c_span["trace_id"] == tid and w3c_span["parent_span_id"] == sid
    assert w3c_span["status"] == "ok"

    other_tid = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    other_sid = "bbbbbbbbbbbbbbbb"
    preferred = asyncio.run(
        invoke(
            {
                "traceparent": f"00-{tid}-{sid}-01",
                "x-trace-id": other_tid,
                "x-parent-span-id": other_sid,
            }
        )
    )
    assert preferred["trace_id"] == other_tid and preferred["parent_span_id"] == other_sid

    # /health is never traced.
    tracer = CaptureTracer()
    middleware = TraceMiddleware(ok_app, service="orders-service", tracer=tracer)
    scope = {"type": "http", "method": "GET", "path": "/health", "headers": []}
    asyncio.run(middleware(scope, None, noop_send))
    assert tracer.spans == []


def test_health_metrics_and_traceparent_parser(client):
    health = client.get("/health")
    assert health.status_code == 200
    payload = health.json()
    assert payload["status"] == "ok" and payload["postgres"] == "ok" and payload["redis"] == "ok"
    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    text = metrics.text
    for metric in (
        "target_requests_total",
        "target_idempotency_replays_total",
        "target_idempotency_fallbacks_total",
        "target_redis_up",
        "target_effects_total",
    ):
        assert metric in text
    from tracer import parse_traceparent

    tid = "4bf92f3577b34da6a3ce929d0e0e4736"
    sid = "00f067aa0ba902b7"
    assert parse_traceparent(f"00-{tid}-{sid}-01") == (tid, sid, "01")
    assert parse_traceparent(f"ff-{tid}-{sid}-01") is None
    assert parse_traceparent(f"00-{'0' * 32}-{sid}-01") is None
    assert parse_traceparent("garbage") is None
