import logging
import math
import time
import uuid
from collections import defaultdict, deque
from typing import Any

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from app.errors import error_payload
from app.logging_config import redact_sensitive
from app.telemetry import start_span

logger = logging.getLogger("tomato.http")


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = max(0, min(len(sorted_vals) - 1, math.ceil((pct / 100.0) * len(sorted_vals)) - 1))
    return round(sorted_vals[idx], 2)


class MetricsRegistry:
    """In-process rolling-window latency (p50/p95/p99) and error-rate tracker."""

    def __init__(self, max_samples: int = 2000) -> None:
        self.max_samples = max_samples
        self.total_requests: int = 0
        self.total_errors: int = 0
        self.status_counts: dict[str, int] = defaultdict(int)
        self.latencies_ms: deque[float] = deque(maxlen=max_samples)
        self.route_latencies: dict[str, deque[float]] = defaultdict(lambda: deque(maxlen=500))
        self.started_at: float = time.time()

    def record(self, route: str, status_code: int, duration_ms: float) -> None:
        self.total_requests += 1
        self.status_counts[str(status_code)] += 1
        if status_code >= 500:
            self.total_errors += 1
        self.latencies_ms.append(duration_ms)
        self.route_latencies[route].append(duration_ms)

    def snapshot(self) -> dict[str, Any]:
        overall = sorted(self.latencies_ms)
        per_route: dict[str, dict[str, Any]] = {}
        for route, vals in list(self.route_latencies.items())[:50]:
            s = sorted(vals)
            per_route[route] = {
                "count": len(s),
                "p50_ms": _percentile(s, 50),
                "p95_ms": _percentile(s, 95),
                "p99_ms": _percentile(s, 99),
            }
        return {
            "uptime_seconds": round(time.time() - self.started_at, 1),
            "total_requests": self.total_requests,
            "total_5xx_errors": self.total_errors,
            "error_rate_pct": round((self.total_errors / max(self.total_requests, 1)) * 100.0, 2),
            "status_counts": dict(self.status_counts),
            "latency_ms": {
                "p50": _percentile(overall, 50),
                "p95": _percentile(overall, 95),
                "p99": _percentile(overall, 99),
            },
            "routes": per_route,
        }


metrics_registry = MetricsRegistry()


class ObservabilityMiddleware(BaseHTTPMiddleware):
    """Adds X-Request-ID, structured JSON request logging, OTel spans, and p95 latency tracking."""

    async def dispatch(self, request: Request, call_next) -> Response:
        req_id = request.headers.get("x-request-id") or str(uuid.uuid4())
        t0 = time.perf_counter()
        path = request.url.path
        method = request.method
        status_code = 500

        with start_span(f"{method} {path}", {"http.method": method, "http.route": path, "request.id": req_id}):
            try:
                response = await call_next(request)
                status_code = response.status_code
                response.headers["X-Request-ID"] = req_id
                return response
            except Exception:
                logger.exception("unhandled_request_error", extra={"extra_fields": {"request_id": req_id, "path": path}})
                status_code = 500
                return JSONResponse(
                    status_code=500,
                    content=error_payload(
                        "INTERNAL_SERVER_ERROR",
                        "An unexpected internal error occurred",
                        {},
                    ),
                    headers={"X-Request-ID": req_id},
                )
            finally:
                duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                # Normalize route template to avoid cardinality explosion from UUIDs
                route_obj = request.scope.get("route")
                route_label = f"{method} {getattr(route_obj, 'path', path)}"
                if not path.endswith("/track"):
                    metrics_registry.record(route_label, status_code, duration_ms)
                extra_fields: dict[str, Any] = {
                    "request_id": req_id,
                    "method": method,
                    "path": path,
                    "status_code": status_code,
                    "duration_ms": duration_ms,
                }
                if request.url.query:
                    extra_fields["query"] = redact_sensitive(request.url.query)
                logger.info(
                    "http_request",
                    extra={"extra_fields": extra_fields},
                )
