import json
import math
import time
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.models import Order, Rider

RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"
RIDER_META_PREFIX = "rider:meta:"
RIDER_ONLINE_PREFIX = "rider:online:"
RIDER_ORDERS_PREFIX = "rider:orders:"
RIDER_EXISTS_PREFIX = "rider:exists:"
RIDER_DBSYNC_PREFIX = "rider:dbsync:"
SURGE_ZONE_PREFIX = "surge:zone:"

_dirty_rider_order_caches: set[str] = set()


def mark_rider_orders_cache_dirty(rider_id: str) -> None:
    _dirty_rider_order_caches.add(rider_id)


def is_rider_orders_cache_dirty(rider_id: str) -> bool:
    return rider_id in _dirty_rider_order_caches


def clear_rider_orders_cache_dirty(rider_id: str) -> None:
    _dirty_rider_order_caches.discard(rider_id)


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    a = min(1.0, max(0.0, a))
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def _zone_key(lat: float, lng: float) -> str:
    # ~2.2 km grid buckets (0.02 deg)
    glat = round(lat / 0.02) * 0.02
    glng = round(lng / 0.02) * 0.02
    return f"{SURGE_ZONE_PREFIX}{glat:.2f}:{glng:.2f}"


async def record_rider_location(
    redis: Redis,
    rider_id: str,
    lat: float,
    lng: float,
    speed_kmh: float | None = None,
    heading: float | None = None,
) -> dict[str, Any]:
    settings = get_settings()
    now_ts = time.time()
    meta_key = f"{RIDER_META_PREFIX}{rider_id}"
    online_key = f"{RIDER_ONLINE_PREFIX}{rider_id}"

    mapping = {
        "lat": str(lat),
        "lng": str(lng),
        "updated_at": str(now_ts),
        "speed_kmh": str(speed_kmh if speed_kmh is not None else 22.0),
        "heading": str(heading if heading is not None else 0.0),
    }

    # Redis GEOADD (Web Mercator EPSG:900913) rejects |lat| > 85.05112878
    geo_lat = max(-85.051128, min(85.051128, lat))
    geo_lng = max(-180.0, min(180.0, lng))

    async with redis.pipeline(transaction=False) as pipe:
        pipe.geoadd(RIDERS_GEO_KEY, (geo_lng, geo_lat, rider_id))
        pipe.hset(meta_key, mapping=mapping)
        pipe.expire(meta_key, 3600)
        pipe.set(online_key, "1", ex=settings.rider_offline_seconds)
        pipe.zadd(RIDERS_LAST_SEEN_KEY, {rider_id: now_ts})
        await pipe.execute()

    return {
        "lat": lat,
        "lng": lng,
        "speed_kmh": speed_kmh if speed_kmh is not None else 22.0,
        "heading": heading if heading is not None else 0.0,
        "updated_at": now_ts,
        "online": True,
    }


async def is_rider_online(redis: Redis, rider_id: str) -> bool:
    return bool(await redis.exists(f"{RIDER_ONLINE_PREFIX}{rider_id}"))


async def get_rider_live_location(redis: Redis, rider_id: str) -> dict[str, Any] | None:
    meta_key = f"{RIDER_META_PREFIX}{rider_id}"
    online_key = f"{RIDER_ONLINE_PREFIX}{rider_id}"
    async with redis.pipeline(transaction=False) as pipe:
        pipe.hgetall(meta_key)
        pipe.exists(online_key)
        meta, online = await pipe.execute()

    if not meta:
        return None

    updated_at = float(meta.get("updated_at", 0.0))
    return {
        "lat": float(meta["lat"]),
        "lng": float(meta["lng"]),
        "speed_kmh": float(meta.get("speed_kmh", 22.0)),
        "heading": float(meta.get("heading", 0.0)),
        "updated_at": updated_at,
        "seconds_since_ping": round(max(0.0, time.time() - updated_at), 1),
        "online": bool(online),
    }


async def find_nearest_online_riders(
    redis: Redis,
    lat: float,
    lng: float,
    radius_km: float,
    count: int = 50,
) -> list[tuple[str, float]]:
    """
    Query Redis GEO index for riders within radius_km sorted by distance,
    filtering out riders whose 60s online TTL has expired.
    """
    geo_lat = max(-85.051128, min(85.051128, lat))
    geo_lng = max(-180.0, min(180.0, lng))
    results = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=geo_lng,
        latitude=geo_lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
    )
    if not results:
        return []

    rider_ids = [r[0] for r in results]
    async with redis.pipeline(transaction=False) as pipe:
        for rid in rider_ids:
            pipe.exists(f"{RIDER_ONLINE_PREFIX}{rid}")
        online_flags = await pipe.execute()

    online_riders: list[tuple[str, float]] = []
    stale_ids: list[str] = []
    for (rid, dist_km), is_on in zip(results, online_flags):
        if is_on:
            online_riders.append((rid, float(dist_km)))
        else:
            stale_ids.append(rid)

    # Lazily prune expired riders from GEO index
    if stale_ids:
        await redis.zrem(RIDERS_GEO_KEY, *stale_ids)

    return online_riders


async def sweep_offline_riders(redis: Redis, db: AsyncSession) -> list[str]:
    """Remove riders silent for > RIDER_OFFLINE_SECONDS from GEO index and mark offline in DB."""
    settings = get_settings()
    cutoff = time.time() - settings.rider_offline_seconds
    stale_ids: list[str] = await redis.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", cutoff)
    if not stale_ids:
        return []

    async with redis.pipeline(transaction=False) as pipe:
        pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
        pipe.zrem(RIDERS_LAST_SEEN_KEY, *stale_ids)
        await pipe.execute()

    await db.execute(update(Rider).where(Rider.id.in_(stale_ids)).values(is_online=False))
    await db.commit()
    return stale_ids


async def record_demand_ping(redis: Redis, lat: float, lng: float, order_id: str) -> None:
    now = time.time()
    zkey = _zone_key(lat, lng)
    async with redis.pipeline(transaction=False) as pipe:
        pipe.zadd(zkey, {order_id: now})
        pipe.zremrangebyscore(zkey, "-inf", now - 900)  # 15-minute window
        pipe.expire(zkey, 1200)
        await pipe.execute()


async def get_zone_surge_info(
    redis: Redis,
    lat: float,
    lng: float,
    radius_km: float = 5.0,
) -> dict[str, Any]:
    now = time.time()
    zkey = _zone_key(lat, lng)
    cache_key = f"surge:cache:{zkey}:{round(radius_km, 1)}"
    cached = await redis.get(cache_key)
    if cached:
        try:
            return json.loads(cached)
        except json.JSONDecodeError:
            pass

    await redis.zremrangebyscore(zkey, "-inf", now - 900)
    recent_orders = int(await redis.zcard(zkey))
    online_riders = await find_nearest_online_riders(redis, lat, lng, radius_km=radius_km, count=200)
    supply = len(online_riders)

    ratio = recent_orders / max(supply, 1)
    if ratio >= 3.0:
        multiplier = 2.0
        level = "extreme"
    elif ratio >= 2.0:
        multiplier = 1.5
        level = "high"
    elif ratio >= 1.2:
        multiplier = 1.25
        level = "moderate"
    else:
        multiplier = 1.0
        level = "normal"

    result = {
        "zone_key": zkey,
        "recent_orders_15m": recent_orders,
        "online_riders_nearby": supply,
        "demand_supply_ratio": round(ratio, 2),
        "surge_multiplier": multiplier,
        "surge_level": level,
    }
    await redis.set(cache_key, json.dumps(result), ex=5)
    return result


async def cache_rider_active_order(redis: Redis, rider_id: str, order: Order) -> None:
    key = f"{RIDER_ORDERS_PREFIX}{rider_id}"
    meta = {
        "status": order.status,
        "pickup_lat": order.pickup_lat,
        "pickup_lng": order.pickup_lng,
        "dropoff_lat": order.dropoff_lat,
        "dropoff_lng": order.dropoff_lng,
    }
    async with redis.pipeline(transaction=False) as pipe:
        pipe.hset(key, order.id, json.dumps(meta))
        pipe.expire(key, 7200)
        await pipe.execute()


async def remove_rider_active_order(redis: Redis, rider_id: str, order_id: str) -> None:
    await redis.hdel(f"{RIDER_ORDERS_PREFIX}{rider_id}", order_id)


async def get_rider_active_orders_cached(redis: Redis, rider_id: str) -> dict[str, dict[str, Any]]:
    raw_map = await redis.hgetall(f"{RIDER_ORDERS_PREFIX}{rider_id}")
    result: dict[str, dict[str, Any]] = {}
    for oid, val in raw_map.items():
        try:
            result[oid] = json.loads(val)
        except (TypeError, json.JSONDecodeError):
            continue
    return result


async def reconcile_rider_active_orders(
    redis: Redis,
    db: AsyncSession,
    rider_id: str,
) -> dict[str, dict[str, Any]]:
    """Atomically rebuild rider:orders:{id} in Redis from PostgreSQL source of truth."""
    res = await db.execute(
        select(Order).where(
            Order.rider_id == rider_id,
            Order.status.in_(["READY", "PICKED_UP"]),
        )
    )
    active_orders = res.scalars().all()
    key = f"{RIDER_ORDERS_PREFIX}{rider_id}"
    rebuilt: dict[str, dict[str, Any]] = {}

    async with redis.pipeline(transaction=True) as pipe:
        pipe.delete(key)
        for order in active_orders:
            meta = {
                "status": order.status,
                "pickup_lat": order.pickup_lat,
                "pickup_lng": order.pickup_lng,
                "dropoff_lat": order.dropoff_lat,
                "dropoff_lng": order.dropoff_lng,
            }
            pipe.hset(key, order.id, json.dumps(meta))
            rebuilt[order.id] = meta
        if active_orders:
            pipe.expire(key, 7200)
        await pipe.execute()

    clear_rider_orders_cache_dirty(rider_id)
    return rebuilt


async def should_sync_rider_db(redis: Redis, rider_id: str, interval_seconds: int = 30) -> bool:
    return bool(await redis.set(f"{RIDER_DBSYNC_PREFIX}{rider_id}", "1", nx=True, ex=interval_seconds))


def build_tracking_fields(
    eta_minutes: float | None,
    rider_loc: dict[str, Any] | None,
) -> dict[str, Any]:
    return {
        "eta_minutes": eta_minutes,
        "eta_seconds": int(round(eta_minutes * 60)) if eta_minutes is not None else None,
        "lat": rider_loc["lat"] if rider_loc else None,
        "lng": rider_loc["lng"] if rider_loc else None,
        "rider_location": rider_loc,
    }


def compute_eta_from_coords(
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_loc: dict[str, Any] | None,
) -> float | None:
    if status in ("DELIVERED", "CANCELLED"):
        return 0.0

    road_factor = 1.3
    default_speed_kmh = 22.0

    if rider_loc is not None:
        raw_speed = float(rider_loc.get("speed_kmh") or default_speed_kmh)
        if not math.isfinite(raw_speed):
            raw_speed = default_speed_kmh
        speed_kmh = max(12.0, min(45.0, raw_speed))
        rlat = float(rider_loc["lat"])
        rlng = float(rider_loc["lng"])

        if status == "PICKED_UP":
            dist_km = haversine_km(rlat, rlng, dropoff_lat, dropoff_lng) * road_factor
            eta = (dist_km / speed_kmh) * 60.0 + 1.0
            return round(max(1.0, eta), 1)
        else:
            to_pickup_km = haversine_km(rlat, rlng, pickup_lat, pickup_lng) * road_factor
            to_dropoff_km = (
                haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng) * road_factor
            )
            eta = ((to_pickup_km + to_dropoff_km) / speed_kmh) * 60.0 + 3.0
            return round(max(2.0, eta), 1)

    # Fallback before rider assignment
    trip_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng) * road_factor
    base_minutes = (trip_km / default_speed_kmh) * 60.0
    prep_buffer = 8.0 if status in ("PLACED", "ACCEPTED") else 4.0
    return round(max(3.0, base_minutes + prep_buffer), 1)


def compute_order_eta_minutes(order: Order, rider_loc: dict[str, Any] | None) -> float | None:
    return compute_eta_from_coords(
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_loc=rider_loc,
    )
