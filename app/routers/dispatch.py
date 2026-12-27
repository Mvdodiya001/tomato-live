import asyncio

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import require_roles
from app.database import get_db
from app.metrics import metrics_registry
from app.models import User
from app.redis_client import get_redis
from app.services.ai_support import get_active_orders_delay_summary
from app.services.geo import get_zone_surge_info

router = APIRouter(tags=["Health & Dispatch Ops"])


@router.get("/api/health")
async def health_check(db: AsyncSession = Depends(get_db)) -> dict:
    await asyncio.wait_for(db.execute(text("SELECT 1")), timeout=3.0)
    redis = await get_redis()
    await asyncio.wait_for(redis.ping(), timeout=3.0)
    return {"status": "ok", "database": "connected", "redis": "connected"}


@router.get("/api/health/live")
async def liveness_probe() -> dict:
    """Fast process liveness check for load balancers and container orchestrators."""
    return {"status": "alive"}


@router.get("/api/health/ready")
async def readiness_probe(db: AsyncSession = Depends(get_db)):
    """Readiness probe verifying PostgreSQL and Redis connectivity within strict timeouts."""
    checks: dict[str, str] = {"database": "unknown", "redis": "unknown"}
    try:
        await asyncio.wait_for(db.execute(text("SELECT 1")), timeout=3.0)
        checks["database"] = "ok"
    except Exception:
        checks["database"] = "unavailable"

    try:
        redis = await get_redis()
        await asyncio.wait_for(redis.ping(), timeout=3.0)
        checks["redis"] = "ok"
    except Exception:
        checks["redis"] = "unavailable"

    ready = all(v == "ok" for v in checks.values())
    return JSONResponse(
        status_code=200 if ready else 503,
        content={"status": "ready" if ready else "degraded", "checks": checks},
    )


@router.get("/api/metrics")
async def get_metrics() -> dict:
    """Rolling-window p50/p95/p99 API latency, status distribution, and 5xx error rate."""
    return metrics_registry.snapshot()


@router.get("/api/dispatch/surge")
async def get_surge_status(
    lat: float = Query(default=12.9716, ge=-90.0, le=90.0),
    lng: float = Query(default=77.5946, ge=-180.0, le=180.0),
    radius_km: float = Query(default=5.0, ge=0.5, le=50.0),
) -> dict:
    redis = await get_redis()
    return await get_zone_surge_info(redis, lat=lat, lng=lng, radius_km=radius_km)


@router.get("/api/ops/delays")
async def list_ops_delays(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0, le=100_000),
    _admin: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
) -> dict:
    redis = await get_redis()
    return await get_active_orders_delay_summary(db=db, redis=redis, limit=limit, offset=offset)
