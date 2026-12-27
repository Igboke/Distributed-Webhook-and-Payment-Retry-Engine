#!/usr/bin/env python3
"""Stdlib-only load generator and latency probe for the webhook engine.

It signs unique Paystack webhooks, drives them through nginx at a configurable rate,
reports HTTP status counts and accept-latency percentiles, then waits until every accepted
event's two delivery tasks reach a terminal state and reports delivery latency from server
timestamps (`received_at` → latest task `updated_at`). That separates *ingestion latency*
(edge + HMAC + Postgres transaction) from *delivery latency* (queue wait/NOTIFY wakeup,
worker claim, target call, retries).

Examples:
    make loadtest
    python3 scripts/loadtest.py --requests 200 --rate 15 --concurrency 8
    python3 scripts/loadtest.py --requests 100 --rate 0 --concurrency 20  # burst/429 test
    python3 scripts/loadtest.py --requests 20 --rate 5 --no-verify         # ingest only

Configuration is read from the environment or repository .env (WEBHOOK_URL,
WEBHOOK_SECRET), matching scripts/simulate.py.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import math
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent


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
    values.update(os.environ)
    return values


CFG = load_config()
BASE_URL = CFG.get("WEBHOOK_URL", "http://localhost:8090").rstrip("/")
SECRET = CFG.get("WEBHOOK_SECRET", "")


def request_json(
    method: str, url: str, body: bytes | None, headers: dict[str, str], timeout: float = 15.0
) -> tuple[int, Any, dict[str, str]]:
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None, dict(response.headers)
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw.decode("utf-8", "replace")
        return exc.code, parsed, dict(exc.headers)
    except urllib.error.URLError as exc:
        return 0, {"error": str(exc.reason)}, {}


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    index = max(0, min(len(sorted_values) - 1, math.ceil(pct / 100.0 * len(sorted_values)) - 1))
    return sorted_values[index]


def parse_time(value: Any) -> datetime:
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def delivery_ms(event: dict[str, Any]) -> float | None:
    """Server-timestamp delivery latency: event received_at -> latest task updated_at."""
    received = event.get("received_at")
    tasks = event.get("delivery_tasks") or []
    if not received or len(tasks) != 2:
        return None
    ends = [parse_time(t.get("updated_at")) for t in tasks if t.get("updated_at")]
    if not ends:
        return None
    return (max(ends) - parse_time(received)).total_seconds() * 1000.0


def make_payload(index: int) -> bytes:
    payload = {
        "event": "charge.success",
        "data": {
            "id": 7_000_000_000 + uuid.uuid4().int % 1_000_000_000,
            "reference": f"load_{index}_{uuid.uuid4().hex[:10]}",
            "amount": 10000 + index,
            "currency": "NGN",
            "status": "success",
            "customer": {"email": "loadtest@example.com"},
        },
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Webhook engine load/latency probe")
    parser.add_argument("--requests", type=int, default=40)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="target requests/second (0 = unlimited burst; default 10 stays under nginx 20 r/s)",
    )
    parser.add_argument("--timeout", type=float, default=60.0, help="delivery settle timeout")
    parser.add_argument("--no-verify", action="store_true", help="skip end-to-end settle polling")
    args = parser.parse_args(argv)

    if not SECRET:
        print("error: WEBHOOK_SECRET is empty; set it in .env or the environment", file=sys.stderr)
        return 2
    if args.requests < 1 or args.concurrency < 1:
        print("error: --requests and --concurrency must be >= 1", file=sys.stderr)
        return 2

    print(
        f"=== loadtest base={BASE_URL} requests={args.requests} concurrency={args.concurrency} "
        f"rate={'burst' if args.rate <= 0 else f'{args.rate:g}/s'} ==="
    )

    accepted: list[tuple[str, float]] = []  # (event_id, accepted_at)
    statuses: dict[int, int] = {}
    latencies_ms: list[float] = []
    lock = threading.Lock()
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    started = time.perf_counter()
    next_slot = started

    def one(index: int) -> None:
        nonlocal next_slot
        raw = make_payload(index)
        signature = hmac.new(SECRET.encode("utf-8"), raw, hashlib.sha512).hexdigest()
        if interval > 0:
            with lock:
                slot = next_slot
                next_slot += interval
            delay = slot - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
        t0 = time.perf_counter()
        status, body, _ = request_json(
            "POST",
            f"{BASE_URL}/webhooks/paystack",
            raw,
            {"Content-Type": "application/json", "X-Paystack-Signature": signature},
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        accepted_at = time.perf_counter()
        with lock:
            statuses[status] = statuses.get(status, 0) + 1
            latencies_ms.append(elapsed_ms)
            if status == 202 and isinstance(body, dict) and isinstance(body.get("event_id"), str):
                accepted.append((body["event_id"], accepted_at))

    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        list(pool.map(one, range(args.requests)))

    elapsed = time.perf_counter() - started
    latencies_ms.sort()
    ok = statuses.get(202, 0)
    print(f"ingest wall time: {elapsed:.2f}s ({args.requests / elapsed:.1f} req/s attempted)")
    print("ingest statuses: " + ", ".join(f"{code or 'network'}={count}" for code, count in sorted(statuses.items())))
    print(
        "ingest latency ms: "
        f"p50={percentile(latencies_ms, 50):.1f} p95={percentile(latencies_ms, 95):.1f} "
        f"p99={percentile(latencies_ms, 99):.1f} max={max(latencies_ms, default=0):.1f}"
    )
    print(f"accepted (202): {ok}/{args.requests}")

    if args.no_verify or not accepted:
        return 0 if ok > 0 and not any(code >= 500 or code == 0 for code in statuses) else 1

    # Poll until both tasks per accepted event are terminal; record delivery wall time.
    # Up to 100 events fit in one GET /api/events?limit=100, which avoids generating 40+
    # inspection requests per poll (and tripping nginx's 20 r/s limit on the probe itself).
    pending = {event_id: accepted_at for event_id, accepted_at in accepted}
    settle_delivery: list[float] = []
    failed_tasks = 0
    deadline = time.monotonic() + args.timeout
    bulk = len(pending) <= 100
    while pending and time.monotonic() < deadline:
        if bulk:
            status, listing, _ = request_json(
                "GET", f"{BASE_URL}/api/events?limit=100", None, {"Accept": "application/json"}
            )
            events = listing.get("events") if status == 200 and isinstance(listing, dict) else []
            for ev in events or []:
                event_id = ev.get("id")
                if event_id not in pending:
                    continue
                tasks = ev.get("delivery_tasks") or []
                if len(tasks) == 2 and all(t.get("status") in ("succeeded", "dead_letter") for t in tasks):
                    failed_tasks += sum(1 for t in tasks if t.get("status") == "dead_letter")
                    latency = delivery_ms(ev)
                    if latency is not None:
                        settle_delivery.append(latency)
                    pending.pop(event_id)
            if pending:
                time.sleep(0.1)
        else:
            for event_id in list(pending):
                status, detail, _ = request_json(
                    "GET", f"{BASE_URL}/api/events/{event_id}", None, {"Accept": "application/json"}
                )
                if status != 200 or not isinstance(detail, dict):
                    continue
                tasks = detail.get("delivery_tasks") or []
                if len(tasks) == 2 and all(t.get("status") in ("succeeded", "dead_letter") for t in tasks):
                    failed_tasks += sum(1 for t in tasks if t.get("status") == "dead_letter")
                    latency = delivery_ms({**detail.get("event", {}), "delivery_tasks": tasks})
                    if latency is not None:
                        settle_delivery.append(latency)
                    pending.pop(event_id)
            if pending:
                time.sleep(0.25)

    settle_delivery.sort()
    terminal = len(settle_delivery)
    print(
        f"delivery settled: {terminal}/{ok} within {args.timeout:.0f}s; "
        f"dead_letter_tasks={failed_tasks}"
    )
    if settle_delivery:
        print(
            "delivery latency (server timestamps) ms: "
            f"p50={percentile(settle_delivery, 50):.0f} p95={percentile(settle_delivery, 95):.0f} "
            f"p99={percentile(settle_delivery, 99):.0f} max={max(settle_delivery):.0f}"
        )
    if pending:
        print(f"FAIL: {len(pending)} events did not settle; first={next(iter(pending))}", file=sys.stderr)
        return 1
    if failed_tasks:
        print(f"FAIL: {failed_tasks} delivery tasks dead-lettered during loadtest", file=sys.stderr)
        return 1
    if any(code >= 500 or code == 0 for code in statuses):
        print("FAIL: server/network errors observed during loadtest", file=sys.stderr)
        return 1
    print("PASS: loadtest")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
