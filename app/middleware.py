import ipaddress
import time

import jwt
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from app.config import get_settings
from app.errors import error_payload
from app.redis_client import get_redis


class SafeGZipMiddleware:
    """GZip middleware that bypasses SSE (/track) streams to preserve zero-buffering real-time delivery."""

    def __init__(self, app: ASGIApp, minimum_size: int = 500) -> None:
        self.app = app
        self.gzip = GZipMiddleware(app, minimum_size=minimum_size)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope.get("path", "").endswith("/track"):
            await self.app(scope, receive, send)
            return
        await self.gzip(scope, receive, send)


class NullByteGuardMiddleware:
    """Pure-ASGI guard rejecting null bytes (%00 / \\x00) in HTTP paths, queries, or headers."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            raw_path: bytes = scope.get("raw_path") or b""
            path_str: str = scope.get("path") or ""
            query_bytes: bytes = scope.get("query_string") or b""
            has_null = (
                b"\x00" in raw_path
                or b"%00" in raw_path.lower()
                or "\x00" in path_str
                or b"\x00" in query_bytes
                or b"%00" in query_bytes.lower()
            )
            if not has_null:
                for k, v in scope.get("headers") or ():
                    if b"\x00" in k or b"\x00" in v:
                        has_null = True
                        break
            if has_null:
                resp = JSONResponse(
                    status_code=422,
                    content=error_payload("VALIDATION_ERROR", "Null bytes are not permitted", {}),
                )
                await resp(scope, receive, send)
                return
        await self.app(scope, receive, send)


def _parse_trusted_networks(raw_cidrs: str) -> list[ipaddress.IPv4Network | ipaddress.IPv6Network]:
    nets: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for part in raw_cidrs.split(","):
        token = part.strip()
        if not token:
            continue
        try:
            nets.append(ipaddress.ip_network(token, strict=False))
        except ValueError:
            continue
    return nets


def _is_trusted_ip(
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address,
    nets: list[ipaddress.IPv4Network | ipaddress.IPv6Network],
) -> bool:
    return any(ip_obj in net for net in nets)


def _extract_client_ip(request: Request, trusted_cidrs_raw: str) -> str:
    """
    Determine the real client IP without trusting spoofable leftmost X-Forwarded-For values.
    Only honors X-Forwarded-For when the immediate TCP peer belongs to a configured trusted proxy.
    Walks X-Forwarded-For right-to-left and picks the rightmost valid non-trusted hop.
    """
    peer_host = request.client.host if request.client else "unknown"
    trusted_nets = _parse_trusted_networks(trusted_cidrs_raw)
    try:
        peer_ip = ipaddress.ip_address(peer_host)
    except ValueError:
        return peer_host

    if not _is_trusted_ip(peer_ip, trusted_nets):
        return str(peer_ip)

    xff = request.headers.get("x-forwarded-for", "")
    if not xff:
        return str(peer_ip)

    valid_hops: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = []
    for raw_hop in reversed(xff.split(",")):
        tok = raw_hop.strip()
        if not tok:
            continue
        try:
            hop_ip = ipaddress.ip_address(tok)
        except ValueError:
            return str(peer_ip)
        valid_hops.append(hop_ip)
        if not _is_trusted_ip(hop_ip, trusted_nets):
            return str(hop_ip)

    if valid_hops:
        return str(valid_hops[0])
    return str(peer_ip)


class RedisRateLimitMiddleware(BaseHTTPMiddleware):
    """
    Bonus: Redis sliding-window rate limiter.
    Exempts /docs, /openapi.json, /api/health, and /api/eval/* so automated
    benchmarks and eval actor seeding are never blocked.
    """

    EXEMPT_PREFIXES = ("/docs", "/redoc", "/openapi.json", "/api/health", "/api/metrics", "/api/eval")

    async def dispatch(self, request: Request, call_next) -> Response:
        settings = get_settings()
        if not settings.rate_limit_enabled:
            return await call_next(request)

        path = request.url.path
        if any(path.startswith(prefix) for prefix in self.EXEMPT_PREFIXES):
            return await call_next(request)

        client_ip = _extract_client_ip(request, settings.trusted_proxy_cidrs)
        is_auth_or_webhook = path.startswith("/api/auth/") or path.startswith("/api/payments/webhook")

        # Never allow fake/unverified Bearer tokens to bypass rate limits
        identity = f"ip:{client_ip}"
        if not is_auth_or_webhook:
            auth_header = request.headers.get("authorization", "")
            if auth_header.startswith("Bearer "):
                raw_token = auth_header[7:].strip()
                if raw_token:
                    try:
                        decoded = jwt.decode(
                            raw_token,
                            settings.jwt_secret,
                            algorithms=[settings.jwt_algorithm],
                            options={"require": ["sub", "exp"]},
                        )
                        sub = decoded.get("sub")
                        if isinstance(sub, str) and sub:
                            identity = f"usr:{sub}"
                    except jwt.InvalidTokenError:
                        identity = f"ip:{client_ip}"

        if path.startswith("/api/auth/"):
            limit = settings.auth_rate_limit_per_minute
            bucket = "auth"
        elif path.startswith("/api/support/"):
            limit = settings.ai_support_rate_limit_per_minute
            bucket = "ai"
        elif path.startswith("/api/payments/webhook"):
            limit = settings.webhook_rate_limit_per_minute
            bucket = "webhook"
        elif path.endswith("/location"):
            limit = settings.location_ping_rate_limit_per_minute
            bucket = "loc"
        else:
            limit = settings.rate_limit_requests_per_minute
            bucket = "api"
        window_seconds = 60
        now = time.time()
        window_start = now - window_seconds
        key = f"rl:{bucket}:{identity}"

        try:
            redis = await get_redis()
            async with redis.pipeline(transaction=True) as pipe:
                pipe.zremrangebyscore(key, "-inf", window_start)
                pipe.zadd(key, {f"{now}:{id(request)}": now})
                pipe.zcard(key)
                pipe.expire(key, window_seconds + 5)
                _, _, count, _ = await pipe.execute()
        except Exception:
            # Fail open if Redis is momentarily unreachable
            return await call_next(request)

        remaining = max(0, limit - int(count))
        if int(count) > limit:
            return JSONResponse(
                status_code=429,
                content=error_payload(
                    "RATE_LIMIT_EXCEEDED",
                    f"Rate limit exceeded ({limit} requests per minute)",
                    {"limit": limit, "window_seconds": window_seconds},
                ),
                headers={
                    "Retry-After": str(window_seconds),
                    "X-RateLimit-Limit": str(limit),
                    "X-RateLimit-Remaining": "0",
                },
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response
