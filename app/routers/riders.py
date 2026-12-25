from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.database import get_db
from app.errors import AppError
from app.models import Order, OrderOffer, Rider, User
from app.redis_client import get_redis
from app.schemas import (
    AcceptOfferResponse,
    RiderLocationPing,
    RiderOfferItem,
    RiderOffersResponse,
)
from app.services.dispatch import accept_offer_atomic
from app.services.geo import compute_order_eta_minutes, record_rider_location
from app.services.tracking import publish_order_event

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _authorize_rider_access(rider_id: str, user: User) -> None:
    if user.role == "admin":
        return
    if user.role == "rider" and user.id == rider_id:
        return
    raise AppError(403, "FORBIDDEN_RIDER_ACCESS", "You can only act on your own rider profile")


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    body: RiderLocationPing,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> dict:
    _authorize_rider_access(rider_id, user)

    redis = await get_redis()
    loc = await record_rider_location(
        redis=redis,
        rider_id=rider_id,
        lat=body.lat,
        lng=body.lng,
        speed_kmh=body.speed_kmh,
        heading=body.heading,
    )

    # Lightweight DB status update (only mark online/last_seen without heavy row locking)
    now = datetime.now(UTC)
    await db.execute(
        update(Rider)
        .where(Rider.id == rider_id)
        .values(is_online=True, last_lat=body.lat, last_lng=body.lng, last_seen_at=now)
    )
    await db.commit()

    # Broadcast live location & updated ETA to any active orders assigned to this rider
    active_orders_res = await db.execute(
        select(Order).where(
            Order.rider_id == rider_id,
            Order.status.in_(["READY", "PICKED_UP"]),
        )
    )
    active_orders = active_orders_res.scalars().all()
    for order in active_orders:
        eta = compute_order_eta_minutes(order, loc)
        await publish_order_event(
            redis,
            order.id,
            "rider_location",
            {
                "status": order.status,
                "rider_id": rider_id,
                "rider_location": loc,
                "eta_minutes": eta,
            },
        )

    return {
        "rider_id": rider_id,
        "location": loc,
        "broadcast_orders": len(active_orders),
    }


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: str,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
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
    result = await accept_offer_atomic(db=db, redis=redis, rider_id=rider_id, offer_id=offer_id)
    return AcceptOfferResponse(**result)
