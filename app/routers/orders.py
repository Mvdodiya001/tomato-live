import asyncio
import contextlib
import hashlib
import json
import logging
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Request, Response, WebSocket, WebSocketDisconnect, status
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import decode_access_token, get_current_user, get_current_user_sse
from app.database import get_db, get_session_factory
from app.errors import AppError
from app.models import IdempotencyKey, Order, OrderEvent, OrderOffer, Restaurant, User
from app.redis_client import get_arq_pool, get_redis
from app.schemas import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.services.geo import (
    build_tracking_fields,
    cache_rider_active_order,
    compute_order_eta_minutes,
    get_rider_live_location,
    mark_rider_orders_cache_dirty,
    record_demand_ping,
    remove_rider_active_order,
)
from app.services.state_machine import apply_status_transition
from app.services.tracking import publish_order_event, subscribe_order_events

logger = logging.getLogger("tomato.orders")
router = APIRouter(tags=["Orders & Live Tracking"])


def _hash_request(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _serialize_order(order: Order, eta_minutes: float | None = None) -> dict[str, Any]:
    return OrderResponse(
        id=order.id,
        customer_id=order.customer_id,
        restaurant_id=order.restaurant_id,
        rider_id=order.rider_id,
        status=order.status,
        payment_status=order.payment_status,
        total=order.total,
        items=order.items or [],
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        batch_group_id=order.batch_group_id,
        is_batched=order.batch_group_id is not None,
        surge_multiplier=order.surge_multiplier,
        eta_minutes=eta_minutes,
        created_at=order.created_at,
        updated_at=order.updated_at,
    ).model_dump(mode="json")


async def _check_order_visibility(order: Order, user: User, db: AsyncSession | None = None) -> None:
    if user.role == "admin":
        return
    if user.role == "customer" and order.customer_id == user.id:
        return
    if user.role == "restaurant" and order.restaurant_id == user.id:
        return
    if user.role == "rider":
        if order.rider_id == user.id:
            return
        if db is not None:
            now = datetime.now(UTC)
            offer_res = await db.execute(
                select(OrderOffer.id)
                .where(
                    OrderOffer.order_id == order.id,
                    OrderOffer.rider_id == user.id,
                    OrderOffer.status == "PENDING",
                    OrderOffer.expires_at > now,
                )
                .limit(1)
            )
            if offer_res.scalar_one_or_none() is not None:
                return
    raise AppError(403, "FORBIDDEN_ORDER_ACCESS", "You do not have permission to view this order")


@router.post("/api/orders", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order(
    body: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    if user.role not in ("customer", "admin"):
        raise AppError(403, "FORBIDDEN_ROLE", "Only customers or admins can place orders")

    payload_dict = body.model_dump(mode="json")
    req_hash = _hash_request(payload_dict)

    # Trim, validate length, and scope Idempotency-Key per user to prevent cross-tenant leaks
    scoped_idem_key: str | None = None
    if idempotency_key is not None:
        cleaned_key = idempotency_key.strip()
        if cleaned_key:
            if len(cleaned_key) > 200:
                raise AppError(
                    422,
                    "VALIDATION_ERROR",
                    "Idempotency-Key must be at most 200 characters",
                )
            scoped_idem_key = f"{user.id}:{cleaned_key}"

    # Check existing idempotency key first
    if scoped_idem_key:
        existing_res = await db.execute(
            select(IdempotencyKey).where(IdempotencyKey.key == scoped_idem_key)
        )
        existing = existing_res.scalar_one_or_none()
        if existing is not None:
            if existing.request_hash != req_hash:
                raise AppError(
                    409,
                    "IDEMPOTENCY_KEY_CONFLICT",
                    "Idempotency-Key was already used with a different request payload",
                )
            return JSONResponse(
                status_code=existing.response_status,
                content=existing.response_body,
                headers={"X-Idempotent-Replay": "true"},
            )

    rest_res = await db.execute(select(Restaurant).where(Restaurant.id == body.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()
    if restaurant is None:
        raise AppError(404, "RESTAURANT_NOT_FOUND", f"Restaurant '{body.restaurant_id}' not found")

    if body.delivery_location is not None:
        dropoff_lat = body.delivery_location.lat
        dropoff_lng = body.delivery_location.lng
    else:
        dropoff_lat = body.dropoff_lat if body.dropoff_lat is not None else restaurant.lat + 0.015
        dropoff_lng = body.dropoff_lng if body.dropoff_lng is not None else restaurant.lng + 0.015

    order = Order(
        customer_id=user.id,
        restaurant_id=restaurant.id,
        status="PLACED",
        payment_status="PENDING",
        items=[item.model_dump() for item in body.items],
        total=float(body.total or 0.0),
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
    )
    db.add(order)
    await db.flush()

    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="ORDER_PLACED",
            actor_id=user.id,
            actor_role=user.role,
            payload={"total": order.total, "restaurant_id": restaurant.id},
        )
    )

    serialized = _serialize_order(order, eta_minutes=None)

    if scoped_idem_key:
        db.add(
            IdempotencyKey(
                key=scoped_idem_key,
                user_id=user.id,
                request_hash=req_hash,
                response_status=status.HTTP_201_CREATED,
                response_body=serialized,
                order_id=order.id,
            )
        )

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        if scoped_idem_key:
            # Concurrent duplicate request won the race — return its saved response
            existing_res = await db.execute(
                select(IdempotencyKey).where(IdempotencyKey.key == scoped_idem_key)
            )
            existing = existing_res.scalar_one_or_none()
            if existing is not None:
                if existing.request_hash != req_hash:
                    raise AppError(
                        409,
                        "IDEMPOTENCY_KEY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload",
                    )
                return JSONResponse(
                    status_code=existing.response_status,
                    content=existing.response_body,
                    headers={"X-Idempotent-Replay": "true"},
                )
        raise

    try:
        redis = await get_redis()
        await record_demand_ping(redis, order.pickup_lat, order.pickup_lng, order.id)
    except Exception:
        logger.exception("Failed to record demand ping for order %s", order.id)
    return JSONResponse(status_code=status.HTTP_201_CREATED, content=serialized)


@router.get("/api/orders/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    await _check_order_visibility(order, user, db)

    rider_loc = None
    try:
        redis = await get_redis()
        rider_loc = await get_rider_live_location(redis, order.rider_id) if order.rider_id else None
    except Exception:
        logger.exception("Failed to fetch live rider location for order %s", order.id)
    eta = compute_order_eta_minutes(order, rider_loc)
    return _serialize_order(order, eta_minutes=eta)


@router.post("/api/orders/{order_id}/status", response_model=OrderResponse)
async def update_order_status(
    order_id: str,
    body: UpdateOrderStatusRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    order, changed, previous = await apply_status_transition(
        db=db,
        order=order,
        target_status=body.status,
        actor=user,
        reason=body.reason,
    )
    await db.commit()
    await db.refresh(order)

    rider_loc = None
    eta = compute_order_eta_minutes(order, None)
    try:
        redis = await get_redis()
        if changed and order.rider_id:
            if order.status in ("DELIVERED", "CANCELLED"):
                await remove_rider_active_order(redis, order.rider_id, order.id)
            elif order.status in ("READY", "PICKED_UP"):
                await cache_rider_active_order(redis, order.rider_id, order)

        rider_loc = await get_rider_live_location(redis, order.rider_id) if order.rider_id else None
        eta = compute_order_eta_minutes(order, rider_loc)

        if changed:
            await publish_order_event(
                redis,
                order.id,
                "status_update",
                {
                    "status": order.status,
                    "previous_status": previous,
                    "rider_id": order.rider_id,
                    **build_tracking_fields(eta, rider_loc),
                },
            )
    except Exception:
        if order.rider_id:
            mark_rider_orders_cache_dirty(order.rider_id)
        logger.exception("Post-commit Redis notification failed for order %s", order.id)

    # M4: Enqueue async dispatch job when order becomes READY (never dispatch inside HTTP)
    if changed and order.status == "READY" and order.rider_id is None:
        try:
            arq_pool = await get_arq_pool()
            await arq_pool.enqueue_job("dispatch_order", order.id)
        except Exception:
            # 10s stuck-order cron will recover dispatch once Redis/arq is reachable
            logger.exception("Failed to enqueue dispatch_order for order %s", order.id)

    return _serialize_order(order, eta_minutes=eta)


@router.get("/api/orders/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    max_events: int | None = Query(default=None, ge=1, le=1000),
    user: User = Depends(get_current_user_sse),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    await _check_order_visibility(order, user, db)

    redis = await get_redis()
    rider_loc = await get_rider_live_location(redis, order.rider_id) if order.rider_id else None
    eta = compute_order_eta_minutes(order, rider_loc)

    snapshot = {
        "event": "snapshot",
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "rider_id": order.rider_id,
        **build_tracking_fields(eta, rider_loc),
        "timestamp": datetime.now(UTC).isoformat(),
    }

    async def event_stream():
        sent = 0
        yield f"event: snapshot\ndata: {json.dumps(snapshot)}\n\n"
        sent += 1
        if max_events is not None and sent >= max_events:
            return
        async with contextlib.aclosing(subscribe_order_events(redis, order_id, keepalive_seconds=15.0)) as events:
            async for event in events:
                if await request.is_disconnected():
                    break
                if event is None:
                    yield ": keepalive\n\n"
                else:
                    ev_name = event.get("event", "update")
                    yield f"event: {ev_name}\ndata: {json.dumps(event)}\n\n"
                    sent += 1
                    if max_events is not None and sent >= max_events:
                        break

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.websocket("/ws/orders/{order_id}/track")
async def track_order_ws(
    websocket: WebSocket,
    order_id: str,
    token: str | None = Query(default=None),
):
    auth_header = websocket.headers.get("authorization", "")
    raw_token = token
    if not raw_token and auth_header.lower().startswith("bearer "):
        raw_token = auth_header.split(" ", 1)[1].strip()

    if not raw_token:
        await websocket.close(code=4401)
        return

    try:
        payload = decode_access_token(raw_token)
        user_id = payload.get("sub")
    except AppError:
        await websocket.close(code=4401)
        return

    session_factory = get_session_factory()
    async with session_factory() as db:
        user_res = await db.execute(select(User).where(User.id == user_id))
        user = user_res.scalar_one_or_none()
        order_res = await db.execute(select(Order).where(Order.id == order_id))
        order = order_res.scalar_one_or_none()
        if user is None or order is None:
            await websocket.close(code=4404)
            return
        try:
            await _check_order_visibility(order, user, db)
        except AppError:
            await websocket.close(code=4403)
            return

    await websocket.accept()
    redis = await get_redis()
    rider_loc = await get_rider_live_location(redis, order.rider_id) if order.rider_id else None
    eta = compute_order_eta_minutes(order, rider_loc)
    await websocket.send_json(
        {
            "event": "snapshot",
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "rider_id": order.rider_id,
            **build_tracking_fields(eta, rider_loc),
            "timestamp": datetime.now(UTC).isoformat(),
        }
    )

    async def _forward_events() -> None:
        try:
            async with contextlib.aclosing(subscribe_order_events(redis, order_id, keepalive_seconds=20.0)) as events:
                async for event in events:
                    if event is None:
                        await websocket.send_json({"event": "ping"})
                    else:
                        await websocket.send_json(event)
        except (WebSocketDisconnect, asyncio.CancelledError):
            return

    async def _wait_disconnect() -> None:
        try:
            while True:
                msg = await websocket.receive()
                if msg.get("type") == "websocket.disconnect":
                    return
        except (WebSocketDisconnect, asyncio.CancelledError):
            return

    forward_task = asyncio.create_task(_forward_events())
    disconnect_task = asyncio.create_task(_wait_disconnect())
    try:
        _done, pending = await asyncio.wait(
            {forward_task, disconnect_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
    except (WebSocketDisconnect, asyncio.CancelledError):
        for task in (forward_task, disconnect_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(forward_task, disconnect_task, return_exceptions=True)
