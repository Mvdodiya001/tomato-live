import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from arq.connections import ArqRedis
from redis.asyncio import Redis
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.errors import AppError
from app.models import Order, OrderEvent, OrderOffer, Rider
from app.services.geo import (
    build_tracking_fields,
    cache_rider_active_order,
    compute_order_eta_minutes,
    find_nearest_online_riders,
    get_rider_live_location,
    get_zone_surge_info,
    haversine_km,
    mark_rider_orders_cache_dirty,
)
from app.services.tracking import publish_order_event

logger = logging.getLogger("tomato.dispatch")


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _is_order_batchable(existing_orders: list[Order], new_order: Order) -> bool:
    """
    Bonus: Check if any of a rider's active READY/PICKED_UP orders has a pickup
    and dropoff along the same route as `new_order`.
    """
    settings = get_settings()
    for existing in existing_orders:
        pickup_dist = haversine_km(
            existing.pickup_lat, existing.pickup_lng, new_order.pickup_lat, new_order.pickup_lng
        )
        dropoff_dist = haversine_km(
            existing.dropoff_lat, existing.dropoff_lng, new_order.dropoff_lat, new_order.dropoff_lng
        )
        if (
            pickup_dist <= settings.batching_max_pickup_distance_km
            and dropoff_dist <= settings.batching_max_dropoff_distance_km
        ):
            return True
    return False


async def dispatch_order_job(
    db: AsyncSession,
    redis: Redis,
    arq_pool: ArqRedis | None,
    order_id: str,
    retry_count: int = 0,
) -> dict[str, Any]:
    """
    Async dispatch worker logic (M4 + Bonus batching & surge-aware assignment).
    Never runs inside the HTTP request.
    """
    settings = get_settings()
    now = _utcnow()

    order_res = await db.execute(select(Order).where(Order.id == order_id))
    order = order_res.scalar_one_or_none()
    if order is None:
        return {"status": "not_found", "order_id": order_id}

    if order.status != "READY" or order.rider_id is not None:
        return {"status": "skipped", "order_id": order_id, "order_status": order.status, "rider_id": order.rider_id}

    # Expire any stale pending offers for this order
    await db.execute(
        update(OrderOffer)
        .where(
            OrderOffer.order_id == order_id,
            OrderOffer.status == "PENDING",
            OrderOffer.expires_at <= now,
        )
        .values(status="EXPIRED", responded_at=now)
    )
    await db.commit()

    # Check if an active (non-expired) pending offer already exists
    active_offer_res = await db.execute(
        select(OrderOffer).where(
            OrderOffer.order_id == order_id,
            OrderOffer.status == "PENDING",
            OrderOffer.expires_at > now,
        )
    )
    active_offer = active_offer_res.scalar_one_or_none()
    if active_offer is not None:
        return {"status": "offer_already_pending", "offer_id": active_offer.id, "order_id": order_id}

    # Gather riders already offered this order (expired/rejected) so we move to the next rider
    prev_res = await db.execute(
        select(OrderOffer)
        .where(OrderOffer.order_id == order_id)
        .order_by(OrderOffer.created_at.asc())
    )
    prev_offers = prev_res.scalars().all()
    tried_rider_ids = {o.rider_id for o in prev_offers}
    last_rider_id = prev_offers[-1].rider_id if prev_offers else None
    attempt_number = len(prev_offers) + 1

    # Bonus: Surge-aware zone multiplier & dynamic radius expansion
    surge_info = await get_zone_surge_info(redis, order.pickup_lat, order.pickup_lng)
    surge_multiplier = surge_info["surge_multiplier"]

    radii = [
        settings.dispatch_initial_radius_km * (1.25 if surge_multiplier > 1.2 else 1.0),
        settings.dispatch_initial_radius_km * 2.5,
        settings.dispatch_max_radius_km,
    ]

    candidate_pairs: list[tuple[str, float]] = []
    fallback_nearby: list[tuple[str, float]] = []
    for radius_km in radii:
        nearby = await find_nearest_online_riders(
            redis, order.pickup_lat, order.pickup_lng, radius_km=radius_km, count=100
        )
        if nearby and not fallback_nearby:
            fallback_nearby = nearby
        filtered = [(rid, dist) for rid, dist in nearby if rid not in tried_rider_ids]
        if filtered:
            candidate_pairs = filtered
            break

    # If every nearby rider has already been tried and timed out, cycle back
    # (excluding only the most recent rider when multiple riders are available)
    if not candidate_pairs and fallback_nearby:
        reoffer_others = [(rid, dist) for rid, dist in fallback_nearby if rid != last_rider_id]
        candidate_pairs = reoffer_others if reoffer_others else fallback_nearby

    if not candidate_pairs:
        # Retry in 5s up to 12 times; 10s stuck-order cron keeps recovering beyond that
        if arq_pool is not None and retry_count < 12:
            await arq_pool.enqueue_job(
                "dispatch_order",
                order_id,
                retry_count + 1,
                _defer_by=5,
            )
        return {"status": "no_riders_available", "order_id": order_id, "retry_count": retry_count}

    candidate_ids = [rid for rid, _ in candidate_pairs]
    dist_map = {rid: dist for rid, dist in candidate_pairs}

    # Count live PENDING offers per candidate rider in one grouped query to prevent offer pileups
    pending_rows = (
        await db.execute(
            select(OrderOffer.rider_id, func.count(OrderOffer.id))
            .where(
                OrderOffer.rider_id.in_(candidate_ids),
                OrderOffer.status == "PENDING",
                OrderOffer.expires_at > now,
            )
            .group_by(OrderOffer.rider_id)
        )
    ).all()
    pending_counts = {rid: int(cnt) for rid, cnt in pending_rows}

    riders_res = await db.execute(
        select(Rider).where(
            Rider.id.in_(candidate_ids),
            Rider.active_orders_count < Rider.capacity,
        )
    )
    eligible_riders = [
        r
        for r in riders_res.scalars().all()
        if (r.active_orders_count + pending_counts.get(r.id, 0)) < r.capacity
    ]
    if not eligible_riders:
        if arq_pool is not None and retry_count < 12:
            await arq_pool.enqueue_job(
                "dispatch_order",
                order_id,
                retry_count + 1,
                _defer_by=5,
            )
        return {"status": "no_capacity_available", "order_id": order_id, "retry_count": retry_count}

    # Batch-load active orders for all busy candidate riders in a single query (eliminates N+1)
    busy_rider_ids = [r.id for r in eligible_riders if r.active_orders_count > 0]
    active_orders_by_rider: dict[str, list[Order]] = {}
    if busy_rider_ids:
        active_res = await db.execute(
            select(Order).where(
                Order.rider_id.in_(busy_rider_ids),
                Order.status.in_(["READY", "PICKED_UP"]),
            )
        )
        for active_order in active_res.scalars().all():
            if active_order.rider_id is not None:
                active_orders_by_rider.setdefault(active_order.rider_id, []).append(active_order)

    # Score candidates: nearest distance + route batching bonus + surge preference
    scored: list[tuple[float, Rider, float, bool]] = []
    for rider in eligible_riders:
        dist_km = dist_map[rider.id]
        is_batched = False
        effective_score = dist_km

        if rider.active_orders_count > 0:
            rider_active = active_orders_by_rider.get(rider.id, [])
            if _is_order_batchable(rider_active, order):
                is_batched = True
                # Reward route-compatible batching, even more during surge
                effective_score -= 1.2 * surge_multiplier
            else:
                # Slight penalty for non-batched busy rider so idle nearby riders go first
                effective_score += 1.5
        elif surge_multiplier >= 1.5 and rider.capacity >= 2:
            # Under high surge, slightly prefer higher-capacity riders who can later batch
            effective_score -= 0.25

        scored.append((effective_score, rider, dist_km, is_batched))

    scored.sort(key=lambda item: item[0])
    # Extract primitive IDs before locking/rolling back so SQLAlchemy expiration never triggers lazy loads
    candidate_queue = [(r.id, dist_km, is_batched) for _, r, dist_km, is_batched in scored]

    for candidate_rider_id, cand_dist_km, cand_is_batched in candidate_queue:
        # Lock Rider row FOR UPDATE (deterministic Rider -> Order -> OrderOffer lock order)
        # so concurrent dispatch workers cannot over-offer a single rider.
        locked_rider = (
            await db.execute(
                select(Rider).where(Rider.id == candidate_rider_id).with_for_update()
            )
        ).scalar_one_or_none()
        if locked_rider is None:
            await db.rollback()
            continue

        live_pending = int(
            (
                await db.execute(
                    select(func.count(OrderOffer.id)).where(
                        OrderOffer.rider_id == locked_rider.id,
                        OrderOffer.status == "PENDING",
                        OrderOffer.expires_at > now,
                    )
                )
            ).scalar_one()
            or 0
        )
        if (locked_rider.active_orders_count + live_pending) >= locked_rider.capacity:
            await db.rollback()
            continue

        expires_at = now + timedelta(seconds=settings.offer_timeout_seconds)
        offer = OrderOffer(
            order_id=order_id,
            rider_id=locked_rider.id,
            status="PENDING",
            attempt_number=attempt_number,
            distance_km=round(cand_dist_km, 3),
            is_batched=cand_is_batched,
            surge_multiplier=surge_multiplier,
            expires_at=expires_at,
        )
        try:
            db.add(offer)
            # Persist surge multiplier on the order
            await db.execute(
                update(Order).where(Order.id == order_id).values(surge_multiplier=surge_multiplier)
            )
            db.add(
                OrderEvent(
                    order_id=order_id,
                    event_type="OFFER_SENT",
                    actor_id=locked_rider.id,
                    actor_role="rider",
                    payload={
                        "offer_id": offer.id,
                        "rider_id": locked_rider.id,
                        "attempt": attempt_number,
                        "distance_km": round(cand_dist_km, 3),
                        "is_batched": cand_is_batched,
                        "surge_multiplier": surge_multiplier,
                        "expires_at": expires_at.isoformat(),
                    },
                )
            )
            await db.commit()
        except IntegrityError:
            # Partial unique index ix_order_offers_one_pending_per_order prevented duplicate concurrent offer
            await db.rollback()
            return {"status": "concurrent_offer_already_created", "order_id": order_id}

        if arq_pool is not None:
            await arq_pool.enqueue_job(
                "check_offer_timeout",
                offer.id,
                _defer_by=settings.offer_timeout_seconds,
            )

        return {
            "status": "offer_created",
            "offer_id": offer.id,
            "order_id": order_id,
            "rider_id": locked_rider.id,
            "distance_km": round(cand_dist_km, 3),
            "is_batched": cand_is_batched,
            "surge_multiplier": surge_multiplier,
            "expires_at": expires_at.isoformat(),
        }

    if arq_pool is not None and retry_count < 12:
        await arq_pool.enqueue_job(
            "dispatch_order",
            order_id,
            retry_count + 1,
            _defer_by=5,
        )
    return {"status": "no_capacity_available", "order_id": order_id, "retry_count": retry_count}


async def check_offer_timeout_job(
    db: AsyncSession,
    redis: Redis,
    arq_pool: ArqRedis | None,
    offer_id: str,
) -> dict[str, Any]:
    """
    Runs 30s after an offer is created. If still PENDING and expired, marks EXPIRED
    and triggers dispatch_order to offer the order to the next nearest rider.
    """
    now = _utcnow()
    res = await db.execute(select(OrderOffer).where(OrderOffer.id == offer_id).with_for_update())
    offer = res.scalar_one_or_none()
    if offer is None:
        return {"status": "not_found", "offer_id": offer_id}

    if offer.status != "PENDING":
        return {"status": "already_resolved", "offer_id": offer_id, "offer_status": offer.status}

    if offer.expires_at > now:
        return {"status": "not_expired_yet", "offer_id": offer_id}

    offer.status = "EXPIRED"
    offer.responded_at = now
    db.add(
        OrderEvent(
            order_id=offer.order_id,
            event_type="OFFER_EXPIRED",
            actor_id=offer.rider_id,
            actor_role="rider",
            payload={"offer_id": offer.id, "attempt": offer.attempt_number},
        )
    )
    await db.commit()

    if arq_pool is not None:
        await arq_pool.enqueue_job("dispatch_order", offer.order_id, 0)

    return {"status": "expired_and_requeued", "offer_id": offer_id, "order_id": offer.order_id}


async def redispatch_stuck_orders_job(
    db: AsyncSession,
    redis: Redis,
    arq_pool: ArqRedis | None,
    limit: int = 50,
) -> int:
    """
    Recover any READY unassigned order that has no live (non-expired) PENDING offer.
    Prevents permanent stranding after worker restarts or >60s rider droughts.
    """
    now = _utcnow()
    live_pending_subq = select(OrderOffer.order_id).where(
        OrderOffer.status == "PENDING",
        OrderOffer.expires_at > now,
    )
    stuck_res = await db.execute(
        select(Order.id)
        .where(
            Order.status == "READY",
            Order.rider_id.is_(None),
            ~Order.id.in_(live_pending_subq),
        )
        .order_by(Order.ready_at.asc().nullsfirst())
        .limit(limit)
    )
    stuck_order_ids = list(stuck_res.scalars().all())
    count = 0
    for oid in stuck_order_ids:
        if arq_pool is not None:
            await arq_pool.enqueue_job("dispatch_order", oid, 0)
        else:
            await dispatch_order_job(db=db, redis=redis, arq_pool=None, order_id=oid, retry_count=0)
        count += 1
    return count


async def accept_offer_atomic(
    db: AsyncSession,
    redis: Redis,
    rider_id: str,
    offer_id: str,
    arq_pool: ArqRedis | None = None,
) -> dict[str, Any]:
    """
    Concurrency-safe offer acceptance using deterministic row-level locks (FOR UPDATE):
    1. Lock Rider row -> 2. Lock Order row -> 3. Lock OrderOffer row.
    Prevents double assignment AND guarantees active_orders_count <= capacity.
    """
    now = _utcnow()

    # Initial unlocked lookup to obtain order_id and verify rider ownership
    peek_res = await db.execute(select(OrderOffer).where(OrderOffer.id == offer_id))
    peek_offer = peek_res.scalar_one_or_none()
    if peek_offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
    if peek_offer.rider_id != rider_id:
        raise AppError(403, "FORBIDDEN_OFFER", "This offer does not belong to the specified rider")

    order_id = peek_offer.order_id

    # Deterministic lock ordering: Rider -> Order -> OrderOffer (prevents deadlocks)
    rider_res = await db.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
    rider = rider_res.scalar_one_or_none()
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")

    order_res = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    offer_res = await db.execute(select(OrderOffer).where(OrderOffer.id == offer_id).with_for_update())
    offer = offer_res.scalar_one_or_none()
    assert offer is not None

    if offer.status != "PENDING":
        raise AppError(
            409,
            f"OFFER_{offer.status}",
            f"Offer is no longer pending (current status: {offer.status})",
        )

    if offer.expires_at <= now:
        offer.status = "EXPIRED"
        offer.responded_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type="OFFER_EXPIRED",
                actor_id=rider.id,
                actor_role="rider",
                payload={"offer_id": offer.id, "reason": "accepted_after_timeout"},
            )
        )
        await db.commit()
        raise AppError(409, "OFFER_EXPIRED", "Offer has expired and can no longer be accepted")

    if order.rider_id is not None:
        offer.status = "CANCELLED"
        offer.responded_at = now
        await db.commit()
        raise AppError(409, "ORDER_ALREADY_ASSIGNED", "Order has already been assigned to another rider")

    if order.status != "READY":
        offer.status = "CANCELLED"
        offer.responded_at = now
        await db.commit()
        raise AppError(
            409,
            "ORDER_NOT_DISPATCHABLE",
            f"Order cannot be accepted in status '{order.status}'",
        )

    if rider.active_orders_count >= rider.capacity:
        # Fail fast: reject this offer and immediately re-dispatch instead of waiting 30s
        offer.status = "REJECTED"
        offer.responded_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type="OFFER_REJECTED_CAPACITY",
                actor_id=rider.id,
                actor_role="rider",
                payload={
                    "offer_id": offer.id,
                    "active_orders": rider.active_orders_count,
                    "capacity": rider.capacity,
                },
            )
        )
        await db.commit()
        if arq_pool is not None:
            try:
                await arq_pool.enqueue_job("dispatch_order", order.id, 0)
            except Exception:
                logger.exception("Failed to re-enqueue dispatch after capacity rejection for order %s", order.id)
        raise AppError(
            409,
            "RIDER_AT_CAPACITY",
            f"Rider is already at full capacity ({rider.active_orders_count}/{rider.capacity})",
            {"active_orders": rider.active_orders_count, "capacity": rider.capacity},
        )

    # Link batch group if this is a batched route assignment
    batch_group_id: str | None = None
    if offer.is_batched and rider.active_orders_count > 0:
        existing_res = await db.execute(
            select(Order)
            .where(Order.rider_id == rider.id, Order.status.in_(["READY", "PICKED_UP"]))
            .limit(1)
        )
        existing_order = existing_res.scalar_one_or_none()
        if existing_order is not None:
            batch_group_id = existing_order.batch_group_id or str(uuid.uuid4())
            existing_order.batch_group_id = batch_group_id
            order.batch_group_id = batch_group_id

    # Atomic assignment
    offer.status = "ACCEPTED"
    offer.responded_at = now
    order.rider_id = rider.id
    order.assigned_at = now
    order.updated_at = now
    rider.active_orders_count += 1

    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="OFFER_ACCEPTED",
            actor_id=rider.id,
            actor_role="rider",
            payload={
                "offer_id": offer.id,
                "rider_id": rider.id,
                "rider_active_orders": rider.active_orders_count,
                "rider_capacity": rider.capacity,
                "is_batched": offer.is_batched,
                "batch_group_id": batch_group_id,
            },
        )
    )
    await db.commit()

    # Keep Redis active-order cache in sync for Redis-only location hot path
    try:
        await cache_rider_active_order(redis, rider.id, order)
    except Exception:
        mark_rider_orders_cache_dirty(rider.id)
        logger.exception("Failed to cache active order %s for rider %s", order.id, rider.id)

    # Publish realtime tracking update with updated ETA
    try:
        rider_loc = await get_rider_live_location(redis, rider.id)
        eta = compute_order_eta_minutes(order, rider_loc)
        await publish_order_event(
            redis,
            order.id,
            "rider_assigned",
            {
                "status": order.status,
                "rider_id": rider.id,
                **build_tracking_fields(eta, rider_loc),
                "is_batched": offer.is_batched,
                "batch_group_id": batch_group_id,
            },
        )
    except Exception:
        logger.exception("Failed to publish rider_assigned event for order %s", order.id)

    return {
        "offer_id": offer.id,
        "order_id": order.id,
        "rider_id": rider.id,
        "status": "ACCEPTED",
        "rider_active_orders": rider.active_orders_count,
        "rider_capacity": rider.capacity,
        "is_batched": offer.is_batched,
        "batch_group_id": batch_group_id,
    }


async def reject_offer_atomic(
    db: AsyncSession,
    arq_pool: ArqRedis | None,
    rider_id: str,
    offer_id: str,
) -> dict[str, Any]:
    now = _utcnow()
    res = await db.execute(select(OrderOffer).where(OrderOffer.id == offer_id).with_for_update())
    offer = res.scalar_one_or_none()
    if offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
    if offer.rider_id != rider_id:
        raise AppError(403, "FORBIDDEN_OFFER", "This offer does not belong to the specified rider")
    if offer.status != "PENDING":
        raise AppError(
            409,
            f"OFFER_{offer.status}",
            f"Offer is no longer pending (current status: {offer.status})",
        )

    offer.status = "REJECTED"
    offer.responded_at = now
    db.add(
        OrderEvent(
            order_id=offer.order_id,
            event_type="OFFER_REJECTED",
            actor_id=rider_id,
            actor_role="rider",
            payload={"offer_id": offer.id, "attempt": offer.attempt_number},
        )
    )
    await db.commit()

    requeued = False
    if arq_pool is not None:
        try:
            await arq_pool.enqueue_job("dispatch_order", offer.order_id, 0)
            requeued = True
        except Exception:
            logger.exception("Failed to re-enqueue dispatch after reject for order %s", offer.order_id)

    return {
        "offer_id": offer.id,
        "order_id": offer.order_id,
        "rider_id": rider_id,
        "status": "REJECTED",
        "requeued": requeued,
    }
