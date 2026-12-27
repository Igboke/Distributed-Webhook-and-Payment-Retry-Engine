"""Reusable Traced telemetry for the FastAPI target services.

Two pieces, both stdlib-only apart from being ASGI middleware:

* ``Tracer`` — buffers spans in a bounded queue and POSTs batches to Traced in a daemon
  thread (``{TRACED_URL}/spans``, ``Content-Type: application/json``, optional
  ``X-API-Key`` only when ``TRACED_API_KEY`` is non-empty). Telemetry must never block or
  fail a business request: if the queue is full or Traced is down, spans are dropped and
  counted.
* ``TraceMiddleware`` — a pure-ASGI middleware that extracts ``X-Trace-Id`` and
  ``X-Parent-Span-Id`` from the incoming request, times the request, records one child
  span for this service, and marks ``status: "error"`` for 5xx responses or unhandled
  exceptions. ``/health`` probes are not traced.

The wire contract requires timestamps in Unix nanoseconds (int64) and 32-hex trace IDs /
16-hex span IDs.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import re
import secrets
import threading
import time
import urllib.error
import urllib.request
from typing import Any

logger = logging.getLogger("traced")

_TRACE_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_SPAN_ID_RE = re.compile(r"^[0-9a-f]{16}$")
# W3C Trace Context: version-traceid-parentid-traceflags (all lowercase hex).
_TRACEPARENT_RE = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def parse_traceparent(value: str) -> tuple[str, str, str] | None:
    """Return ``(trace_id, parent_span_id, trace_flags)`` from a valid W3C header.

    Invalid versions, all-zero trace/span IDs, and malformed values are ignored. This
    keeps the brief's X-Trace-Id / X-Parent-Span-Id contract while letting standard
    W3C-instrumented callers join the same trace.
    """
    match = _TRACEPARENT_RE.match((value or "").strip().lower())
    if not match:
        return None
    version, trace_id, parent_span_id, flags = match.groups()
    if version == "ff" or trace_id == "0" * 32 or parent_span_id == "0" * 16:
        return None
    return trace_id, parent_span_id, flags


class Tracer:
    """Best-effort asynchronous span exporter speaking the Traced /spans contract."""

    def __init__(
        self,
        service_name: str,
        *,
        traced_url: str | None = None,
        api_key: str | None = None,
        batch_size: int = 64,
        flush_interval: float = 1.0,
        buffer_size: int = 2048,
        timeout: float = 5.0,
    ) -> None:
        self.service_name = service_name
        raw_url = os.getenv("TRACED_URL", "http://api:8080") if traced_url is None else traced_url
        self.traced_url = raw_url.strip().rstrip("/")
        raw_key = os.getenv("TRACED_API_KEY", "") if api_key is None else api_key
        self.api_key = raw_key.strip()
        self.batch_size = max(1, batch_size)
        self.flush_interval = max(0.01, flush_interval)
        self.timeout = timeout

        self._queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=max(1, buffer_size))
        self._stop = threading.Event()
        self._start_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._dropped = 0
        self._sent = 0
        self._failed_batches = 0

    # ---- public API -------------------------------------------------------------

    def start(self) -> None:
        """Start the background exporter thread (idempotent)."""
        if not self.traced_url:
            logger.info("tracer disabled for %s (TRACED_URL is empty)", self.service_name)
            return
        with self._start_lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._run, name=f"{self.service_name}-tracer", daemon=True
            )
            self._thread.start()
        logger.info("tracer started for %s -> %s/spans", self.service_name, self.traced_url)

    def record(self, span: dict[str, Any]) -> None:
        """Queue a span without blocking. Drops and counts when disabled or full."""
        if not self.traced_url or self._stop.is_set():
            self._dropped += 1
            return
        try:
            self._queue.put_nowait(span)
        except queue.Full:
            self._dropped += 1

    def close(self, timeout: float = 5.0) -> None:
        """Stop accepting spans, drain what is queued (bounded by timeout), join."""
        self._stop.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    def stats(self) -> dict[str, int]:
        return {"sent": self._sent, "dropped": self._dropped, "failed_batches": self._failed_batches}

    # ---- background worker ------------------------------------------------------

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                first = self._queue.get(timeout=self.flush_interval)
            except queue.Empty:
                continue
            batch = [first]
            # Give concurrent spans a tiny window to join the batch, without adding
            # noticeable latency to a single span.
            window_end = time.monotonic() + min(0.05, self.flush_interval)
            while len(batch) < self.batch_size:
                remaining = window_end - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    batch.append(self._queue.get(timeout=remaining))
                except queue.Empty:
                    break
            self._post(batch)
        # Draining on shutdown: whatever was queued before close() still goes out.
        self._drain()

    def _drain(self) -> None:
        batch: list[dict[str, Any]] = []
        while True:
            try:
                batch.append(self._queue.get_nowait())
            except queue.Empty:
                break
            if len(batch) >= self.batch_size:
                self._post(batch)
                batch = []
        if batch:
            self._post(batch)

    def _post(self, spans: list[dict[str, Any]]) -> None:
        if not spans:
            return
        body = json.dumps({"spans": spans}, separators=(",", ":")).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": f"{self.service_name}-tracer/1.0"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        request = urllib.request.Request(
            f"{self.traced_url}/spans", data=body, headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                response.read()
                if not 200 <= response.status < 300:
                    raise urllib.error.HTTPError(
                        request.full_url, response.status, "non-2xx", response.headers, None
                    )
            self._sent += len(spans)
        except Exception as exc:  # noqa: BLE001 - telemetry must never raise to callers
            self._failed_batches += 1
            self._dropped += len(spans)
            logger.warning("traced export failed (%d spans dropped): %s", len(spans), exc)


class TraceMiddleware:
    """Pure-ASGI middleware that records one Traced child span per request."""

    def __init__(self, app: Any, *, service: str, tracer: Tracer) -> None:
        self.app = app
        self.service = service
        self.tracer = tracer

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        method = scope.get("method", "GET")
        if path == "/health":
            await self.app(scope, receive, send)
            return

        headers: dict[str, str] = {}
        for raw_name, raw_value in scope.get("headers") or []:
            headers[raw_name.decode("latin-1").lower()] = raw_value.decode("latin-1").strip()

        trace_id = headers.get("x-trace-id", "").lower()
        parent_span_id = headers.get("x-parent-span-id", "").lower()
        # Brief-specific headers win when valid; otherwise join a W3C trace.
        if not _TRACE_ID_RE.match(trace_id) or not _SPAN_ID_RE.match(parent_span_id):
            w3c = parse_traceparent(headers.get("traceparent", ""))
            if w3c is not None:
                trace_id, parent_span_id, _flags = w3c
        if not _TRACE_ID_RE.match(trace_id):
            trace_id = secrets.token_hex(16)
        if not _SPAN_ID_RE.match(parent_span_id):
            parent_span_id = ""

        span_id = secrets.token_hex(8)
        start_time = time.time_ns()
        status_code = 500  # stays 500 if the app dies before sending a response start
        error_text: str | None = None

        async def send_wrapper(message: dict[str, Any]) -> None:
            nonlocal status_code
            if message.get("type") == "http.response.start":
                status_code = int(message.get("status", 500))
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except Exception as exc:
            error_text = f"{type(exc).__name__}: {exc}"
            status_code = 500
            raise
        finally:
            end_time = time.time_ns()
            is_error = error_text is not None or status_code >= 500
            tags: dict[str, str] = {
                "http.method": method,
                "http.route": path,
                "http.status": str(status_code),
            }
            idempotency_key = headers.get("x-idempotency-key", "")
            if idempotency_key:
                tags["idempotency.key"] = idempotency_key
            if error_text:
                tags["error"] = error_text[:200]
            span: dict[str, Any] = {
                "trace_id": trace_id,
                "span_id": span_id,
                "service": self.service,
                "operation": f"{method} {path}",
                "start_time": start_time,
                "end_time": end_time,
                "status": "error" if is_error else "ok",
                "tags": tags,
            }
            if parent_span_id:
                span["parent_span_id"] = parent_span_id
            self.tracer.record(span)
