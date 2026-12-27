"""Integration tests for ledger-service Redis+Postgres idempotency.

Requires disposable PostgreSQL/Redis via TEST_DATABASE_URL / TEST_REDIS_URL (or
DATABASE_URL / REDIS_URL). Tests drop/recreate only the ``ledger`` schema and flush Redis
DB 0.
"""

from __future__ import annotations

import json
import os
import threading

import psycopg
import pytest
import redis as sync_redis
from fastapi.testclient import TestClient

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
    "data": {"id": 302961, "reference": "ref_ledger_test", "amount": 250000},
}
BODY = json.dumps(PAYLOAD, separators=(",", ":"))


def _redis() -> sync_redis.Redis:
    return sync_redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


def _reset() -> None:
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS ledger CASCADE")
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
        "/credit-wallet",
        content=body,
        headers={"X-Idempotency-Key": key, "Content-Type": "application/json"},
    )


def state(client: TestClient) -> dict:
    response = client.get("/state")
    assert response.status_code == 200, response.text
    return response.json()


def test_requires_key_and_parses_payload(client):
    assert client.post("/credit-wallet", content=BODY).status_code == 400
    response = post(client, "ledger-key-1")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["service"] == "ledger-service"
    assert body["reference"] == "302961" and body["amount"] == 250000
    assert body["effect"] == "credit_wallet"
    assert body["effects"] == {"credits_applied": 1, "total_amount": 250000}
    assert response.headers["X-Idempotency-Store"] == "redis"


def test_replay_from_redis_survives_restart_and_preserves_sum():
    _reset()
    svc.state.chaos = {"fail_next_n": 0, "error_rate": 0.0, "latency_ms": 0.0}
    with TestClient(svc.app) as first_process:
        first = post(first_process, "ledger-restart")
        assert first.status_code == 200, first.text
        body = first.json()
        replay = post(first_process, "ledger-restart")
        assert replay.status_code == 200
        assert replay.headers["X-Idempotency-Replayed"] == "true"
        assert replay.headers["X-Idempotency-Store"] == "redis"
        assert replay.json() == body

    with TestClient(svc.app) as second_process:
        replay = post(second_process, "ledger-restart")
        assert replay.status_code == 200
        assert replay.headers["X-Idempotency-Store"] == "redis"
        assert replay.json() == body
        assert state(second_process)["effects"] == {
            "credits_applied": 1,
            "total_amount": 250000,
        }
        assert 86000 <= _redis().ttl("webhook-engine:ledger:idem:ledger-restart") <= 86400
    _redis().flushdb()


def test_key_conflict_is_422(client):
    assert post(client, "ledger-conflict").status_code == 200
    changed = json.dumps({**PAYLOAD, "data": {**PAYLOAD["data"], "amount": 1}})
    conflict = post(client, "ledger-conflict", changed)
    assert conflict.status_code == 422
    assert conflict.json() == {"error": "idempotency key reused with different payload"}
    assert state(client)["effects"] == {"credits_applied": 1, "total_amount": 250000}


def test_redis_flush_falls_back_to_postgres_and_repopulates(client):
    first = post(client, "ledger-flush")
    assert first.status_code == 200
    body = first.json()
    _redis().flushdb()
    replay = post(client, "ledger-flush")
    assert replay.status_code == 200
    assert replay.headers["X-Idempotency-Replayed"] == "true"
    assert replay.headers["X-Idempotency-Store"] == "postgres"
    assert replay.json() == body
    assert state(client)["effects"] == {"credits_applied": 1, "total_amount": 250000}
    assert _redis().hget("webhook-engine:ledger:idem:ledger-flush", "state") == "done"


def test_redis_unavailable_uses_postgres_fallback(client):
    original = svc.idempotency.redis
    svc.idempotency.redis = None
    try:
        first = post(client, "ledger-redis-down")
        assert first.status_code == 200, first.text
        assert first.headers["X-Idempotency-Store"] == "postgres"
        replay = post(client, "ledger-redis-down")
        assert replay.status_code == 200
        assert replay.headers["X-Idempotency-Store"] == "postgres"
        assert replay.headers["X-Idempotency-Replayed"] == "true"
        assert replay.json() == first.json()
        assert state(client)["effects"] == {"credits_applied": 1, "total_amount": 250000}
    finally:
        svc.idempotency.redis = original


def test_chaos_rolls_back_and_releases_reservation(client):
    client.post("/chaos", json={"fail_next_n": 1})
    failed = post(client, "ledger-chaos")
    assert failed.status_code == 503
    assert _redis().exists("webhook-engine:ledger:idem:ledger-chaos") == 0
    assert state(client)["effects"] == {"credits_applied": 0, "total_amount": 0}
    retried = post(client, "ledger-chaos")
    assert retried.status_code == 200
    assert retried.json()["effects"] == {"credits_applied": 1, "total_amount": 250000}
    assert state(client)["effects"] == {"credits_applied": 1, "total_amount": 250000}


def test_replay_does_not_consume_chaos(client):
    assert post(client, "ledger-replay-chaos").status_code == 200
    client.post("/chaos", json={"fail_next_n": 1})
    replay = post(client, "ledger-replay-chaos")
    assert replay.status_code == 200 and replay.headers["X-Idempotency-Replayed"] == "true"
    assert client.get("/chaos").json()["fail_next_n"] == 1


def test_concurrent_same_key_credits_once(client):
    results: list[int] = []
    lock = threading.Lock()

    def call() -> None:
        response = post(client, "ledger-concurrent")
        with lock:
            results.append(response.status_code)

    threads = [threading.Thread(target=call) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)
    assert len(results) == 8
    assert all(status in (200, 503) for status in results), results
    assert any(status == 200 for status in results)
    assert state(client)["effects"] == {"credits_applied": 1, "total_amount": 250000}
    final = post(client, "ledger-concurrent")
    assert final.status_code == 200
    assert final.json()["effects"] == {"credits_applied": 1, "total_amount": 250000}


def test_health_and_metrics(client):
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    metrics = client.get("/metrics").text
    assert "target_idempotency_replays_total" in metrics
    assert "target_redis_up" in metrics
    from tracer import parse_traceparent

    tid = "4bf92f3577b34da6a3ce929d0e0e4736"
    sid = "00f067aa0ba902b7"
    assert parse_traceparent(f"00-{tid}-{sid}-01") == (tid, sid, "01")
    assert parse_traceparent(f"00-{tid}-{sid}") is None
