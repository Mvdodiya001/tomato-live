from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.redis_client import get_redis
from app.services.geo import get_zone_surge_info

router = APIRouter(tags=["Health & Dispatch Ops"])


@router.get("/api/health")
async def health_check(db: AsyncSession = Depends(get_db)) -> dict:
    await db.execute(text("SELECT 1"))
    redis = await get_redis()
    await redis.ping()
    return {"status": "ok", "database": "connected", "redis": "connected"}


@router.get("/api/dispatch/surge")
async def get_surge_status(
    lat: float = Query(default=12.9716, ge=-90.0, le=90.0),
    lng: float = Query(default=77.5946, ge=-180.0, le=180.0),
    radius_km: float = Query(default=5.0, ge=0.5, le=50.0),
) -> dict:
    redis = await get_redis()
    return await get_zone_surge_info(redis, lat=lat, lng=lng, radius_km=radius_km)
