#!/usr/bin/env python3
"""One-command sabotage drills for the Distributed Webhook & Payment Retry Engine.

Usage (normally through `make simulate-*`):

    python3 scripts/simulate.py payment
    python3 scripts/simulate.py duplicate
    python3 scripts/simulate.py chaos
    python3 scripts/simulate.py deadletter
    python3 scripts/simulate.py lease

Only the Python standard library is used. Configuration comes from environment variables,
falling back to values in the repository `.env` file (WEBHOOK_SECRET, WEBHOOK_URL,
TRACED_PUBLIC_URL). Each drill prints what it does, asserts the expected state through the
public API (and, for chaos/state checks, `docker compose exec`), and exits non-zero on the
first mismatch so it doubles as evidence.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parent.parent


class DrillError(Exception):
    """A drill expectation failed or the environment is not ready."""


# ---- configuration ------------------------------------------------------------------


def load_config() -> dict[str, str]:
    values: dict[str, str] = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    # Real environment variables override .env.
    values.update(os.environ)
    return values


CFG = load_config()
WEBHOOK_URL = CFG.get("WEBHOOK_URL", "http://localhost:8090").rstrip("/")
TRACED_PUBLIC_URL = CFG.get("TRACED_PUBLIC_URL", "http://localhost:8080").rstrip("/")
WEBHOOK_SECRET = CFG.get("WEBHOOK_SECRET", "")


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise DrillError(message)


# ---- HTTP ---------------------------------------------------------------------------


def http_json(
    method: str,
    url: str,
    body: Any = None,
    headers: dict[str, str] | None = None,
    timeout: float = 15.0,
) -> tuple[int, Any, dict[str, str]]:
    if isinstance(body, (bytes, bytearray)):
        data: bytes | None = bytes(body)
    elif body is not None:
        data = json.dumps(body, separators=(",", ":")).encode("utf-8")
    else:
        data = None
    request = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            parsed: Any
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = raw.decode("utf-8", "replace")
            return response.status, parsed, dict(response.headers)
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw.decode("utf-8", "replace")
        return exc.code, parsed, dict(exc.headers)
    except urllib.error.URLError as exc:
        raise DrillError(
            f"cannot reach {url}: {exc.reason} — is the stack up? run `make up` first"
        ) from exc


def sign(provider: str, raw: bytes) -> tuple[str, str]:
    if provider == "paystack":
        digest = hashlib.sha512
        header = "X-Paystack-Signature"
    elif provider == "stripe":
        digest = hashlib.sha256
        header = "X-Signature"
    else:
        raise DrillError(f"unsupported provider {provider!r}")
    return header, hmac.new(WEBHOOK_SECRET.encode("utf-8"), raw, digest).hexdigest()


def encode(payload: Any) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def post_webhook(provider: str, raw: bytes) -> tuple[int, Any]:
    header, signature = sign(provider, raw)
    status, body, _ = http_json(
        "POST",
        f"{WEBHOOK_URL}/webhooks/{provider}",
        raw,
        {"Content-Type": "application/json", header: signature},
    )
    return status, body


def paystack_payload(amount: int = 250000) -> dict[str, Any]:
    return {
        "event": "charge.success",
        "data": {
            "id": 1_000_000_000 + uuid.uuid4().int % 8_000_000_000,
            "reference": f"ref_{uuid.uuid4().hex[:16]}",
            "amount": amount,
            "currency": "NGN",
            "status": "success",
            "customer": {"email": "drills@example.com"},
        },
    }


def get_event(event_id: str) -> dict[str, Any]:
    status, body, _ = http_json("GET", f"{WEBHOOK_URL}/api/events/{event_id}")
    expect(
        status == 200 and isinstance(body, dict),
        f"GET /api/events/{event_id} returned {status}: {body}",
    )
    return body


def task_named(detail: dict[str, Any], target: str) -> dict[str, Any]:
    for task in detail.get("delivery_tasks", []):
        if task.get("target_name") == target:
            return task
    raise DrillError(f"task for target {target!r} not found in event {detail.get('event', {}).get('id')}")


def wait_event(
    event_id: str,
    predicate: Callable[[dict[str, Any]], bool],
    timeout: float,
    what: str,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        last = get_event(event_id)
        if len(last.get("delivery_tasks", [])) == 2 and predicate(last):
            return last
        time.sleep(0.4)
    raise DrillError(
        f"timed out after {timeout:.0f}s waiting for {what}; last state:\n{format_event(last)}"
    )


def format_event(detail: dict[str, Any] | None) -> str:
    if not detail:
        return "  <no state>"
    lines = []
    for task in detail.get("delivery_tasks", []):
        lines.append(
            f"  {task['target_name']:<16} status={task['status']:<11} "
            f"attempts={task['attempt_count']}/{task['max_attempts']} version={task['version']} "
            f"last_error={task.get('last_error')!r}"
        )
    return "\n".join(lines) or "  <no tasks>"


def parse_time(value: str) -> datetime:
    # Go encodes UTC timestamps as RFC3339Nano, e.g. 2026-12-27T21:10:00.123456Z.
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def orders_attempts(detail: dict[str, Any]) -> list[dict[str, Any]]:
    orders = task_named(detail, "orders-service")
    attempts = [a for a in detail.get("delivery_attempts", []) if a["task_id"] == orders["id"]]
    attempts.sort(key=lambda a: (a["created_at"], a["attempt_number"]))
    return attempts


# ---- docker compose helpers ---------------------------------------------------------


def _compose_exec(service: str, *, env: dict[str, str] | None = None, args: list[str] | None = None) -> str:
    command = ["docker", "compose", "exec", "-T"]
    for key, value in (env or {}).items():
        command += ["-e", f"{key}={value}"]
    command += [service, *(args or [])]
    try:
        proc = subprocess.run(
            command, cwd=ROOT, capture_output=True, text=True, timeout=30, check=False
        )
    except FileNotFoundError as exc:
        raise DrillError("docker CLI not found; drills that touch service chaos/state need Docker Compose") from exc
    if proc.returncode != 0:
        raise DrillError(
            f"`{' '.join(command[:6])} …` failed ({proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}"
        )
    return proc.stdout.strip()


_SERVICE_HTTP_SCRIPT = (
    "import os, urllib.request\n"
    "url = 'http://127.0.0.1:8000' + os.environ['SVC_PATH']\n"
    "body = os.environ.get('SVC_BODY')\n"
    "data = body.encode() if body is not None else None\n"
    "req = urllib.request.Request(url, data=data, headers={'Content-Type': 'application/json'}, "
    "method=os.environ.get('SVC_METHOD', 'GET'))\n"
    "with urllib.request.urlopen(req, timeout=10) as r:\n"
    "    print(r.read().decode())\n"
)


def service_request(service: str, method: str, path: str, payload: Any = None) -> Any:
    env = {"SVC_METHOD": method, "SVC_PATH": path}
    if payload is not None:
        env["SVC_BODY"] = json.dumps(payload)
    out = _compose_exec(service, env=env, args=["python3", "-c", _SERVICE_HTTP_SCRIPT])
    try:
        return json.loads(out.splitlines()[-1])
    except (IndexError, json.JSONDecodeError) as exc:
        raise DrillError(f"unexpected response from {service}{path}: {out!r}") from exc


def service_state(service: str) -> dict[str, Any]:
    return service_request(service, "GET", "/state")


def service_effects(service: str) -> dict[str, int]:
    return service_state(service)["effects"]


def set_chaos(service: str, **fields: Any) -> dict[str, Any]:
    return service_request(service, "POST", "/chaos", fields)


def reset_chaos(service: str) -> None:
    service_request(service, "POST", "/chaos/reset", {})


def reset_all_chaos() -> None:
    for service in ("orders-service", "ledger-service"):
        reset_chaos(service)


def db_exec(sql: str) -> str:
    """Run one SQL statement inside the webhook-db container and return unaligned text."""
    return _compose_exec(
        "webhook-db",
        env={"SQL": sql},
        args=[
            "sh",
            "-c",
            'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -tAc "$SQL"',
        ],
    )


# ---- trace verification -------------------------------------------------------------


def verify_trace(trace_id: str, root_span_id: str, timeout: float = 20.0) -> None:
    """Wait until Traced has the full webhook-api -> worker -> target span tree."""
    deadline = time.monotonic() + timeout
    last = "no response"
    while time.monotonic() < deadline:
        status, body, _ = http_json("GET", f"{TRACED_PUBLIC_URL}/traces/{trace_id}", timeout=5)
        if status == 200 and isinstance(body, dict):
            spans = body.get("spans") or []
            root = next(
                (
                    s
                    for s in spans
                    if s.get("service") == "webhook-api"
                    and s.get("operation") == "webhook.receive"
                    and s.get("span_id") == root_span_id
                    and not s.get("parent_span_id")
                ),
                None,
            )
            workers = {
                s.get("operation"): s
                for s in spans
                if s.get("service") == "webhook-worker"
                and str(s.get("operation", "")).startswith("deliver.")
            }
            w_orders = workers.get("deliver.orders-service")
            w_ledger = workers.get("deliver.ledger-service")
            c_orders = next(
                (
                    s
                    for s in spans
                    if s.get("service") == "orders-service"
                    and w_orders
                    and s.get("parent_span_id") == w_orders.get("span_id")
                ),
                None,
            )
            c_ledger = next(
                (
                    s
                    for s in spans
                    if s.get("service") == "ledger-service"
                    and w_ledger
                    and s.get("parent_span_id") == w_ledger.get("span_id")
                ),
                None,
            )
            if (
                root
                and w_orders
                and w_ledger
                and w_orders.get("parent_span_id") == root_span_id
                and w_ledger.get("parent_span_id") == root_span_id
                and c_orders
                and c_ledger
            ):
                print(f"Trace {trace_id}: {len(spans)} spans, parent chain verified")
                for span in sorted(spans, key=lambda s: (s.get("start_time", 0), s.get("span_id", ""))):
                    print(
                        f"  {span.get('service', ''):<16} {span.get('operation', ''):<26} "
                        f"span={span.get('span_id')} parent={span.get('parent_span_id') or '-':<16} "
                        f"status={span.get('status')}"
                    )
                print(f"  Traced UI: http://localhost:8081/traces/{trace_id}")
                return
            missing = []
            if not root:
                missing.append("root webhook.receive")
            if not w_orders:
                missing.append("deliver.orders-service")
            if not w_ledger:
                missing.append("deliver.ledger-service")
            if not c_orders:
                missing.append("orders-service child span")
            if not c_ledger:
                missing.append("ledger-service child span")
            last = f"{len(spans)} spans, missing: {', '.join(missing)}"
        else:
            last = f"HTTP {status}: {body}"
        time.sleep(0.5)
    raise DrillError(
        f"trace {trace_id} was not complete in Traced after {timeout:.0f}s ({last}); "
        f"TRACED_PUBLIC_URL={TRACED_PUBLIC_URL}"
    )


# ---- drills -------------------------------------------------------------------------


def drill_payment() -> None:
    expect(bool(WEBHOOK_SECRET), "WEBHOOK_SECRET is empty; set it in .env or the environment")
    reset_all_chaos()

    payload = paystack_payload()
    status, body = post_webhook("paystack", encode(payload))
    expect(status == 202, f"expected 202 Accepted from the webhook, got {status}: {body}")
    event_id, trace_id = body.get("event_id"), body.get("trace_id")
    expect(isinstance(event_id, str) and isinstance(trace_id, str), f"unexpected 202 body: {body}")
    expect(len(trace_id) == 32, f"trace_id must be 32 hex chars, got {trace_id!r}")
    print(f"POST /webhooks/paystack -> 202 event_id={event_id} trace_id={trace_id}")

    detail = wait_event(
        event_id,
        lambda d: all(
            t["status"] == "succeeded" and t["attempt_count"] == 1 for t in d["delivery_tasks"]
        ),
        30,
        "both targets to succeed on their first attempt",
    )
    print("Both targets succeeded on attempt 1:")
    print(format_event(detail))
    for task in detail["delivery_tasks"]:
        expect(task["version"] == 1, f"{task['target_name']} version = {task['version']}, want 1")
        expect(task["last_error"] is None, f"{task['target_name']} has last_error {task['last_error']!r}")
    attempts = detail["delivery_attempts"]
    expect(len(attempts) == 2, f"expected 2 delivery attempts, got {len(attempts)}")
    workers = {a["worker_id"] for a in attempts}
    print(f"Attempts recorded by worker replica(s): {', '.join(sorted(workers))}")
    verify_trace(trace_id, detail["event"]["root_span_id"])
    print("PASS: payment drill")


def drill_duplicate() -> None:
    expect(bool(WEBHOOK_SECRET), "WEBHOOK_SECRET is empty; set it in .env or the environment")
    reset_all_chaos()

    payload = paystack_payload()
    raw = encode(payload)

    status, first = post_webhook("paystack", raw)
    expect(status == 202, f"expected 202 for the first delivery, got {status}: {first}")
    event_id, trace_id = first["event_id"], first["trace_id"]
    print(f"1) first delivery              -> 202 event_id={event_id} trace_id={trace_id}")

    status, second = post_webhook("paystack", raw)
    expect(
        status == 200
        and isinstance(second, dict)
        and second.get("status") == "duplicate_ignored"
        and second.get("event_id") == event_id
        and second.get("trace_id") == trace_id,
        f"expected 200 duplicate_ignored with the original IDs, got {status}: {second}",
    )
    print(
        f"2) identical retry             -> 200 status={second['status']} "
        f"event_id={second['event_id']} (same original IDs)"
    )

    modified = json.loads(raw.decode("utf-8"))
    modified["data"]["amount"] = payload["data"]["amount"] + 1
    status, third = post_webhook("paystack", encode(modified))
    expect(
        status == 422
        and isinstance(third, dict)
        and third.get("error") == "idempotency key reused with different payload",
        f"expected 422 hash conflict, got {status}: {third}",
    )
    print(f"3) same event ID, new payload  -> 422 error={third['error']!r}")

    detail = wait_event(
        event_id,
        lambda d: all(t["status"] == "succeeded" for t in d["delivery_tasks"]),
        30,
        "both tasks of the original event to succeed",
    )
    tasks = detail["delivery_tasks"]
    expect(len(tasks) == 2, f"expected exactly 2 delivery tasks, found {len(tasks)}")
    for task in tasks:
        expect(task["attempt_count"] == 1, f"{task['target_name']} attempts = {task['attempt_count']}, want 1")
    print(f"4) delivery_tasks for event    -> {len(tasks)} (one per target, no duplicates created)")
    print(format_event(detail))
    print("PASS: duplicate drill")


def drill_chaos() -> None:
    expect(bool(WEBHOOK_SECRET), "WEBHOOK_SECRET is empty; set it in .env or the environment")
    reset_all_chaos()
    before_orders = service_effects("orders-service").get("orders_processed", 0)
    before_ledger = service_effects("ledger-service").get("credits_applied", 0)

    set_chaos("orders-service", fail_next_n=2)
    print("Injected chaos: orders-service fail_next_n=2 (next 2 deliveries return 503)")

    status, body = post_webhook("paystack", encode(paystack_payload()))
    expect(status == 202, f"expected 202 Accepted, got {status}: {body}")
    event_id = body["event_id"]
    print(f"POST /webhooks/paystack -> 202 event_id={event_id}")

    detail = wait_event(
        event_id,
        lambda d: task_named(d, "orders-service")["status"] == "succeeded"
        and task_named(d, "ledger-service")["status"] == "succeeded",
        60,
        "orders-service to fail twice and then succeed",
    )
    orders = task_named(detail, "orders-service")
    ledger = task_named(detail, "ledger-service")
    expect(
        orders["attempt_count"] == 3,
        f"orders-service attempts = {orders['attempt_count']}, want 3 (two failures + success)",
    )
    expect(
        ledger["attempt_count"] == 1,
        f"ledger-service attempts = {ledger['attempt_count']}, want 1 (independent fan-out)",
    )
    expect(orders["last_error"] is None, f"orders-service last_error = {orders['last_error']!r}, want None")
    print("Final task state:")
    print(format_event(detail))

    attempts = orders_attempts(detail)
    expect(len(attempts) == 3, f"expected 3 recorded attempts for orders-service, got {len(attempts)}")
    statuses = [a["http_status"] for a in attempts]
    expect(statuses == [503, 503, 200], f"orders-service attempt statuses = {statuses}, want [503, 503, 200]")
    ledger_attempts = [
        a for a in detail["delivery_attempts"] if a["task_id"] == ledger["id"]
    ]
    expect(
        len(ledger_attempts) == 1 and ledger_attempts[0]["http_status"] == 200,
        f"ledger-service attempts = {ledger_attempts}, want exactly one HTTP 200",
    )

    t1, t2, t3 = (parse_time(a["created_at"]) for a in attempts)
    gap1 = (t2 - t1).total_seconds()
    gap2 = (t3 - t2).total_seconds()
    expect(gap1 >= 1.9, f"first backoff gap = {gap1:.2f}s, expected >= ~2s (2^1 s + jitter)")
    expect(gap2 >= 3.9, f"second backoff gap = {gap2:.2f}s, expected >= ~4s (2^2 s + jitter)")
    expect(gap2 > gap1, f"backoff did not increase: gaps were {gap1:.2f}s then {gap2:.2f}s")
    print("Attempts (orders-service):")
    for attempt, gap in zip(attempts, [None, gap1, gap2]):
        gap_text = "" if gap is None else f" gap_before={gap:.2f}s"
        print(
            f"  attempt={attempt['attempt_number']} http={attempt['http_status']} "
            f"worker={attempt['worker_id']}{gap_text}"
        )
    print(f"Backoff increased: {gap1:.2f}s then {gap2:.2f}s (expected ~2s then ~4s + jitter 0..0.5s)")

    after_orders = service_effects("orders-service").get("orders_processed", 0)
    after_ledger = service_effects("ledger-service").get("credits_applied", 0)
    expect(
        after_orders - before_orders == 1,
        f"orders_processed delta = {after_orders - before_orders}, want 1 (failed attempts must not apply the effect)",
    )
    expect(
        after_ledger - before_ledger == 1,
        f"credits_applied delta = {after_ledger - before_ledger}, want 1 (ledger must run exactly once)",
    )
    print(
        f"Effects: orders_processed +{after_orders - before_orders}, "
        f"credits_applied +{after_ledger - before_ledger} (ledger was never re-run)"
    )
    reset_all_chaos()
    print("PASS: chaos drill")


def drill_deadletter() -> None:
    expect(bool(WEBHOOK_SECRET), "WEBHOOK_SECRET is empty; set it in .env or the environment")
    reset_all_chaos()
    before_ledger = service_effects("ledger-service").get("credits_applied", 0)

    set_chaos("orders-service", fail_next_n=5)
    print("Injected chaos: orders-service fail_next_n=5 (exhausts the 5-attempt budget)")

    status, body = post_webhook("paystack", encode(paystack_payload()))
    expect(status == 202, f"expected 202 Accepted, got {status}: {body}")
    event_id = body["event_id"]
    print(f"POST /webhooks/paystack -> 202 event_id={event_id}")

    detail = wait_event(
        event_id,
        lambda d: task_named(d, "orders-service")["status"] == "dead_letter"
        and task_named(d, "ledger-service")["status"] == "succeeded",
        90,
        "orders-service to dead-letter after 5 failures",
    )
    orders = task_named(detail, "orders-service")
    ledger = task_named(detail, "ledger-service")
    expect(
        orders["attempt_count"] == 5 and orders["max_attempts"] == 5,
        f"orders-service attempts = {orders['attempt_count']}/{orders['max_attempts']}, want 5/5",
    )
    expect("503" in (orders.get("last_error") or ""), f"orders-service last_error = {orders['last_error']!r}")
    expect(
        ledger["status"] == "succeeded" and ledger["attempt_count"] == 1,
        f"ledger-service = {ledger['status']}/{ledger['attempt_count']}, want succeeded/1",
    )
    print("Dead-letter reached; ledger-service unaffected:")
    print(format_event(detail))

    attempts = orders_attempts(detail)
    expect(len(attempts) == 5, f"expected 5 recorded attempts for orders-service, got {len(attempts)}")
    expect(
        all(a["http_status"] == 503 for a in attempts),
        f"orders-service attempt statuses = {[a['http_status'] for a in attempts]}, want five 503s",
    )
    gaps = [
        (parse_time(b["created_at"]) - parse_time(a["created_at"])).total_seconds()
        for a, b in zip(attempts, attempts[1:])
    ]
    print("Backoff gaps between the 5 attempts: " + ", ".join(f"{g:.2f}s" for g in gaps))

    # Workers never bump `version`, so a dead-lettered task still has version 1. Use a
    # valid but mismatched version (the operator is looking at an outdated/incorrect
    # version) to prove the optimistic check returns 409 rather than overwriting.
    stale_version = orders["version"] + 1
    status, conflict, _ = http_json(
        "POST",
        f"{WEBHOOK_URL}/api/tasks/{orders['id']}/replay",
        {"version": stale_version},
        {"Content-Type": "application/json"},
    )
    expect(
        status == 409 and isinstance(conflict, dict) and conflict.get("error") == "version conflict",
        f"replay with mismatched version {stale_version}: expected 409 version conflict, got {status}: {conflict}",
    )
    print(f"Replay with mismatched version {stale_version} -> 409 error={conflict['error']!r}")

    current_version = orders["version"]
    status, replayed_body, _ = http_json(
        "POST",
        f"{WEBHOOK_URL}/api/tasks/{orders['id']}/replay",
        {"version": current_version},
        {"Content-Type": "application/json"},
    )
    expect(status == 200 and isinstance(replayed_body, dict), f"replay returned {status}: {replayed_body}")
    replayed = replayed_body["task"]
    expect(
        replayed["status"] == "pending"
        and replayed["attempt_count"] == 0
        and replayed["version"] == current_version + 1
        and replayed["locked_until"] is None
        and replayed["last_error"] is None,
        f"unexpected replayed task: {replayed}",
    )
    print(
        f"Replay with current version {current_version} -> 200 status=pending "
        f"attempt_count=0 version={replayed['version']}"
    )

    detail = wait_event(
        event_id,
        lambda d: task_named(d, "orders-service")["status"] == "succeeded"
        and task_named(d, "orders-service")["attempt_count"] == 1
        and task_named(d, "orders-service")["version"] == current_version + 1,
        30,
        "the replayed task to be redelivered and succeed",
    )
    orders_after = task_named(detail, "orders-service")
    ledger_after = task_named(detail, "ledger-service")
    print("After replay:")
    print(format_event(detail))

    all_attempts = orders_attempts(detail)
    expect(len(all_attempts) == 6, f"expected 6 orders-service attempts (5 failed + 1 replay), got {len(all_attempts)}")
    expect(
        all_attempts[-1]["http_status"] == 200,
        f"last orders-service attempt status = {all_attempts[-1]['http_status']}, want 200",
    )
    expect(
        ledger_after["attempt_count"] == 1 and ledger_after["version"] == 1,
        f"replay touched ledger-service: {ledger_after}",
    )
    after_ledger = service_effects("ledger-service").get("credits_applied", 0)
    expect(
        after_ledger - before_ledger == 1,
        f"credits_applied delta = {after_ledger - before_ledger}, want 1 (replay must not re-run ledger)",
    )
    reset_all_chaos()
    print("PASS: dead-letter + replay drill")


def drill_lease() -> None:
    expect(bool(WEBHOOK_SECRET), "WEBHOOK_SECRET is empty; set it in .env or the environment")
    reset_all_chaos()
    before_orders = service_effects("orders-service").get("orders_processed", 0)
    before_ledger = service_effects("ledger-service").get("credits_applied", 0)

    status, body = post_webhook("paystack", encode(paystack_payload()))
    expect(status == 202, f"expected 202 Accepted, got {status}: {body}")
    event_id = body["event_id"]
    detail = wait_event(
        event_id,
        lambda d: all(t["status"] == "succeeded" for t in d["delivery_tasks"]),
        30,
        "both targets to succeed before simulating a stale lease",
    )
    orders = task_named(detail, "orders-service")
    print(f"Event {event_id} delivered normally; now simulating a worker that crashed mid-delivery")

    # Put the task back in `processing` exactly as a worker that claimed it and died
    # (attempt 1, never recorded) would leave behind. First stage a still-live lease so
    # the GET is race-free (the worker cannot reclaim it); then expire the lease.
    db_exec(
        "UPDATE delivery_tasks SET status='processing', attempt_count=1, "
        "locked_until = now() + interval '10 seconds', next_attempt_at = now(), "
        "last_error = 'simulated crash: lease left to expire', updated_at = now() "
        f"WHERE id = '{orders['id']}'"
    )
    stale = get_event(event_id)
    stale_orders = task_named(stale, "orders-service")
    expect(
        stale_orders["status"] == "processing" and stale_orders["attempt_count"] == 1,
        f"could not stage in-flight task: {stale_orders}",
    )
    print(
        f"Staged crashed worker state: orders-service status=processing attempt_count=1 "
        f"live lease (version still {stale_orders['version']}); now expiring the lease"
    )
    db_exec(
        "UPDATE delivery_tasks SET locked_until = now() - interval '1 second', "
        "updated_at = now() "
        f"WHERE id = '{orders['id']}'"
    )

    detail = wait_event(
        event_id,
        lambda d: task_named(d, "orders-service")["status"] == "succeeded"
        and task_named(d, "orders-service")["attempt_count"] == 2,
        30,
        "a worker to reclaim the expired lease and deliver again",
    )
    orders_after = task_named(detail, "orders-service")
    expect(orders_after["status"] == "succeeded", f"orders-service status = {orders_after['status']}")
    expect(orders_after["version"] == stale_orders["version"], "reclaim must not change version")
    attempts = orders_attempts(detail)
    expect(len(attempts) == 2, f"expected 2 orders-service attempts (initial + reclaimed), got {len(attempts)}")
    expect(
        attempts[0]["attempt_number"] == 1 and attempts[1]["attempt_number"] == 2,
        f"attempt numbers = {[a['attempt_number'] for a in attempts]}, want [1, 2]",
    )
    print(
        f"Worker reclaimed the expired lease: orders-service succeeded with "
        f"attempt_count={orders_after['attempt_count']} version={orders_after['version']}"
    )

    after_orders = service_effects("orders-service").get("orders_processed", 0)
    after_ledger = service_effects("ledger-service").get("credits_applied", 0)
    expect(
        after_orders - before_orders == 1,
        f"orders_processed delta = {after_orders - before_orders}, want 1 (the target replayed the cached "
        "idempotent response for the same X-Idempotency-Key)",
    )
    expect(
        after_ledger - before_ledger == 1,
        f"credits_applied delta = {after_ledger - before_ledger}, want 1",
    )
    print(
        "Target idempotency confirmed: orders-service was called twice with the same X-Idempotency-Key "
        "but orders_processed increased by exactly 1"
    )
    print("PASS: stale lease + target idempotency drill")


# ---- CLI ----------------------------------------------------------------------------

DRILLS: dict[str, Callable[[], None]] = {
    "payment": drill_payment,
    "duplicate": drill_duplicate,
    "chaos": drill_chaos,
    "deadletter": drill_deadletter,
    "lease": drill_lease,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Webhook engine sabotage drills")
    parser.add_argument("drill", choices=sorted(DRILLS))
    args = parser.parse_args(argv)
    print(f"=== drill: {args.drill} (webhook={WEBHOOK_URL}) ===")
    try:
        DRILLS[args.drill]()
    except DrillError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
