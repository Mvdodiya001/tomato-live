from datetime import datetime, timezone

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.errors import AppError
from app.models import Order, OrderEvent, OrderOffer, Rider, User

ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


def validate_transition_and_permissions(
    order: Order,
    target_status: str,
    actor: User,
) -> tuple[bool, str]:
    """
    Validate state machine transition and role permissions.
    Returns (is_noop, previous_status).
    """
    current = order.status
    target = target_status.upper()

    # Idempotent no-op if payment webhook already moved PLACED -> ACCEPTED
    # and restaurant/admin subsequently calls status=ACCEPTED.
    if current == "ACCEPTED" and target == "ACCEPTED" and order.payment_status == "PAID":
        if actor.role in ("restaurant", "admin"):
            if actor.role == "restaurant" and order.restaurant_id != actor.id:
                raise AppError(403, "FORBIDDEN_ORDER_ACCESS", "You do not own this restaurant's order")
            return True, current

    allowed = ALLOWED_TRANSITIONS.get(current, set())
    if target not in allowed:
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition order from {current} to {target}",
            {"current_status": current, "target_status": target, "allowed": sorted(allowed)},
        )

    # Payment gate: M6 requires order only be accepted after payment succeeds
    if target == "ACCEPTED" and order.payment_status != "PAID":
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order cannot be accepted before payment succeeds",
            {"payment_status": order.payment_status},
        )

    # Role & ownership authorization per transition
    if actor.role == "admin":
        return False, current

    if target in ("ACCEPTED", "READY"):
        if actor.role != "restaurant" or order.restaurant_id != actor.id:
            raise AppError(
                403,
                "FORBIDDEN_TRANSITION",
                f"Only the order's restaurant or admin can mark an order {target}",
            )
    elif target == "PICKED_UP":
        is_assigned_rider = actor.role == "rider" and order.rider_id == actor.id
        is_order_restaurant = actor.role == "restaurant" and order.restaurant_id == actor.id
        if not (is_assigned_rider or is_order_restaurant):
            raise AppError(
                403,
                "FORBIDDEN_TRANSITION",
                "Only the assigned rider, restaurant, or admin can mark an order PICKED_UP",
            )
    elif target == "DELIVERED":
        if actor.role != "rider" or order.rider_id != actor.id:
            raise AppError(
                403,
                "FORBIDDEN_TRANSITION",
                "Only the assigned rider or admin can mark an order DELIVERED",
            )
    elif target == "CANCELLED":
        if current in ("PLACED", "ACCEPTED"):
            is_owner = (
                (actor.role == "customer" and order.customer_id == actor.id)
                or (actor.role == "restaurant" and order.restaurant_id == actor.id)
            )
            if not is_owner:
                raise AppError(
                    403,
                    "FORBIDDEN_TRANSITION",
                    "Only the customer, restaurant, or admin can cancel this order",
                )
        elif current == "READY":
            if actor.role != "restaurant" or order.restaurant_id != actor.id:
                raise AppError(
                    403,
                    "FORBIDDEN_TRANSITION",
                    "Only the restaurant or admin can cancel a READY order",
                )

    return False, current


async def apply_status_transition(
    db: AsyncSession,
    order: Order,
    target_status: str,
    actor: User,
    reason: str | None = None,
) -> tuple[Order, bool, str]:
    """
    Validate and apply an order status transition inside an active DB transaction.
    Also releases rider capacity on DELIVERED / CANCELLED and cancels pending offers.
    """
    is_noop, previous = validate_transition_and_permissions(order, target_status, actor)
    if is_noop:
        return order, False, previous

    now = datetime.now(timezone.utc)
    target = target_status.upper()
    order.status = target
    order.updated_at = now

    if target == "ACCEPTED":
        order.accepted_at = now
    elif target == "READY":
        order.ready_at = now
    elif target == "PICKED_UP":
        order.picked_up_at = now
    elif target == "DELIVERED":
        order.delivered_at = now
    elif target == "CANCELLED":
        order.cancelled_at = now
        order.cancellation_reason = reason

    # Release rider capacity when order completes or is cancelled after assignment
    if target in ("DELIVERED", "CANCELLED") and order.rider_id is not None:
        rider_res = await db.execute(
            select(Rider).where(Rider.id == order.rider_id).with_for_update()
        )
        rider = rider_res.scalar_one_or_none()
        if rider is not None and rider.active_orders_count > 0:
            rider.active_orders_count -= 1

    # Cancel any pending dispatch offers if order is cancelled or picked up
    if target in ("CANCELLED", "PICKED_UP"):
        await db.execute(
            update(OrderOffer)
            .where(OrderOffer.order_id == order.id, OrderOffer.status == "PENDING")
            .values(status="CANCELLED", responded_at=now)
        )

    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="STATUS_CHANGED",
            actor_id=actor.id,
            actor_role=actor.role,
            payload={"from": previous, "to": target, "reason": reason},
        )
    )
    return order, True, previous
