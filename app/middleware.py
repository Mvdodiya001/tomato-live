import time

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from app.config import get_settings
from app.errors import error_payload
from app.redis_client import get_redis


class RedisRateLimitMiddleware(BaseHTTPMiddleware):
    """
    Bonus: Redis sliding-window rate limiter.
    Exempts /docs, /openapi.json, /api/health, and /api/eval/* so automated
    benchmarks and eval actor seeding are never blocked.
    """

    EXEMPT_PREFIXES = ("/docs", "/redoc", "/openapi.json", "/api/health", "/api/eval")

    async def dispatch(self, request: Request, call_next) -> Response:
        settings = get_settings()
        if not settings.rate_limit_enabled:
            return await call_next(request)

        path = request.url.path
        if any(path.startswith(prefix) for prefix in self.EXEMPT_PREFIXES):
            return await call_next(request)

        # Identify caller by Bearer token fingerprint or client IP
        auth_header = request.headers.get("authorization", "")
        if auth_header.startswith("Bearer ") and len(auth_header) > 20:
            identity = f"tok:{auth_header[-16:]}"
        else:
            client_host = request.client.host if request.client else "unknown"
            identity = f"ip:{client_host}"

        is_location_ping = path.endswith("/location")
        limit = (
            settings.location_ping_rate_limit_per_minute
            if is_location_ping
            else settings.rate_limit_requests_per_minute
        )
        bucket = "loc" if is_location_ping else "api"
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
