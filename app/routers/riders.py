from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.database import get_db
from app.errors import AppError
from app.models import OrderOffer, Rider, User
from app.redis_client import get_arq_pool, get_redis
from app.schemas import (
    AcceptOfferResponse,
    RejectOfferResponse,
    RiderLocationPing,
    RiderOfferItem,
    RiderOffersResponse,
    RiderStatusResponse,
)
from app.services.dispatch import accept_offer_atomic, reject_offer_atomic
from app.services.geo import (
    RIDER_EXISTS_PREFIX,
    build_tracking_fields,
    compute_eta_from_coords,
    get_rider_active_orders_cached,
    get_rider_live_location,
    is_rider_online,
    is_rider_orders_cache_dirty,
    reconcile_rider_active_orders,
    record_rider_location,
    should_sync_rider_db,
)
from app.services.tracking import publish_order_event

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _authorize_rider_access(rider_id: str, user: User) -> None:
    if user.role == "admin":
        return
    if user.role == "rider" and user.id == rider_id:
        return
    raise AppError(403, "FORBIDDEN_RIDER_ACCESS", "You can only act on your own rider profile")


@router.get("/{rider_id}", response_model=RiderStatusResponse)
async def get_rider_status(
    rider_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> RiderStatusResponse:
    _authorize_rider_access(rider_id, user)
    res = await db.execute(select(Rider).where(Rider.id == rider_id))
    rider = res.scalar_one_or_none()
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")

    redis = await get_redis()
    online = await is_rider_online(redis, rider_id)
    loc = await get_rider_live_location(redis, rider_id)
    return RiderStatusResponse(
        id=rider.id,
        capacity=rider.capacity,
        active_orders=rider.active_orders_count,
        online=online,
        location=loc,
        seconds_since_ping=loc["seconds_since_ping"] if loc else None,
    )


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    body: RiderLocationPing,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> dict:
    _authorize_rider_access(rider_id, user)
    redis = await get_redis()

    # Verify rider exists in Postgres (cached in Redis to keep hot path fast) so admins cannot seed phantom riders
    exists_key = f"{RIDER_EXISTS_PREFIX}{rider_id}"
    cold_cache = not await redis.exists(exists_key)
    if cold_cache:
        rider_exists = (await db.execute(select(Rider.id).where(Rider.id == rider_id))).scalar_one_or_none()
        if rider_exists is None:
            raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")
        await redis.set(exists_key, "1", ex=3600)

    loc = await record_rider_location(
        redis=redis,
        rider_id=rider_id,
        lat=body.lat,
        lng=body.lng,
        speed_kmh=body.speed_kmh,
        heading=body.heading,
    )

    # Throttle Postgres last_lat/last_lng sync to at most once every 30s per rider (Redis-only hot path)
    db_synced = False
    if await should_sync_rider_db(redis, rider_id, interval_seconds=30):
        now = datetime.now(UTC)
        await db.execute(
            update(Rider)
            .where(Rider.id == rider_id)
            .values(is_online=True, last_lat=body.lat, last_lng=body.lng, last_seen_at=now)
        )
        await db.commit()
        db_synced = True

    # Re-hydrate rider:orders cache on cold Redis, periodic DB sync, or after a prior dual-write error
    if cold_cache or db_synced or is_rider_orders_cache_dirty(rider_id):
        active_orders = await reconcile_rider_active_orders(redis, db, rider_id)
    else:
        active_orders = await get_rider_active_orders_cached(redis, rider_id)
    for order_id, meta in active_orders.items():
        eta = compute_eta_from_coords(
            status=meta["status"],
            pickup_lat=meta["pickup_lat"],
            pickup_lng=meta["pickup_lng"],
            dropoff_lat=meta["dropoff_lat"],
            dropoff_lng=meta["dropoff_lng"],
            rider_loc=loc,
        )
        await publish_order_event(
            redis,
            order_id,
            "rider_location",
            {
                "status": meta["status"],
                "rider_id": rider_id,
                **build_tracking_fields(eta, loc),
            },
        )

    return {
        "rider_id": rider_id,
        "location": loc,
        "broadcast_orders": len(active_orders),
        "db_synced": db_synced,
    }


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: str,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0, le=100_000),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    _authorize_rider_access(rider_id, user)

    now = datetime.now(UTC)
    res = await db.execute(
        select(OrderOffer)
        .where(
            OrderOffer.rider_id == rider_id,
            OrderOffer.status == "PENDING",
            OrderOffer.expires_at > now,
        )
        .order_by(OrderOffer.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    offers = res.scalars().all()

    return RiderOffersResponse(
        offers=[
            RiderOfferItem(
                offer_id=o.id,
                order_id=o.order_id,
                status=o.status,
                distance_km=o.distance_km,
                is_batched=o.is_batched,
                surge_multiplier=o.surge_multiplier,
                expires_at=o.expires_at,
            )
            for o in offers
        ]
    )


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> AcceptOfferResponse:
    _authorize_rider_access(rider_id, user)
    redis = await get_redis()
    arq_pool = None
    try:
        arq_pool = await get_arq_pool()
    except Exception:
        arq_pool = None
    result = await accept_offer_atomic(
        db=db,
        redis=redis,
        rider_id=rider_id,
        offer_id=offer_id,
        arq_pool=arq_pool,
    )
    return AcceptOfferResponse(**result)


@router.post("/{rider_id}/offers/{offer_id}/reject", response_model=RejectOfferResponse)
async def reject_rider_offer(
    rider_id: str,
    offer_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> RejectOfferResponse:
    _authorize_rider_access(rider_id, user)
    arq_pool = None
    try:
        arq_pool = await get_arq_pool()
    except Exception:
        arq_pool = None
    result = await reject_offer_atomic(
        db=db,
        arq_pool=arq_pool,
        rider_id=rider_id,
        offer_id=offer_id,
    )
    return RejectOfferResponse(**result)
