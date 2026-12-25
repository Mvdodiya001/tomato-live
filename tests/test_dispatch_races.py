import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select, update

from app.database import get_session_factory
from app.models import Order, OrderOffer, Rider
from app.redis_client import get_redis
from app.services.dispatch import (
    check_offer_timeout_job,
    dispatch_order_job,
)
from tests.conftest import sign_webhook


async def _create_ready_order(client: AsyncClient, cust_token: str, rest_id: str, rest_token: str, dropoff_lat=12.98, dropoff_lng=77.60) -> str:
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": f"race-{uuid.uuid4()}"},
            json={"restaurant_id": rest_id, "total": 200.0, "dropoff_lat": dropoff_lat, "dropoff_lng": dropoff_lng},
        )
    ).json()
    wh_body = {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 200.0}}
    raw, sig = sign_webhook(wh_body)
    pay = await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
    assert pay.status_code == 200

    ready = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest_token}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    return order["id"]


@pytest.mark.asyncio
async def test_g1_parallel_dispatch_never_creates_duplicate_offers(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 5, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    order_id = await _create_ready_order(
        client, actors["customers"][0]["token"], actors["restaurants"][0]["id"], actors["restaurants"][0]["token"]
    )
    redis = await get_redis()

    async def run_one():
        async with get_session_factory()() as db:
            return await dispatch_order_job(db, redis, None, order_id)

    results = await asyncio.gather(*[run_one() for _ in range(10)])
    created = [r for r in results if r["status"] == "offer_created"]
    assert len(created) == 1

    async with get_session_factory()() as db:
        pending = (
            await db.execute(
                select(OrderOffer).where(OrderOffer.order_id == order_id, OrderOffer.status == "PENDING")
            )
        ).scalars().all()
        assert len(pending) == 1


@pytest.mark.asyncio
async def test_g1_concurrent_accept_never_exceeds_rider_capacity(client: AsyncClient):
    """
    One rider with capacity=2 receives 5 concurrent offers (for 5 different orders)
    and attempts to accept all 5 simultaneously. Exactly 2 MUST succeed and 3 MUST fail
    with RIDER_AT_CAPACITY.
    """
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_ids = [
        await _create_ready_order(client, cust["token"], rest["id"], rest["token"])
        for _ in range(5)
    ]

    # Insert 5 pending offers directly in DB for the single rider (capacity=2)
    # to specifically race the accept endpoint's FOR UPDATE capacity lock.
    # (dispatch_order_job itself now also prevents piling >capacity pending offers.)
    expires_at = datetime.now(UTC) + timedelta(seconds=30)
    offer_ids: list[str] = []
    async with get_session_factory()() as db:
        for oid in order_ids:
            off = OrderOffer(
                order_id=oid,
                rider_id=rider["id"],
                status="PENDING",
                attempt_number=1,
                distance_km=0.5,
                expires_at=expires_at,
            )
            db.add(off)
            await db.flush()
            offer_ids.append(off.id)
        await db.commit()

    # Fire all 5 accept requests concurrently
    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for offer_id in offer_ids
        ]
    )

    successes = [r for r in responses if r.status_code == 200]
    conflicts = [r for r in responses if r.status_code == 409]
    assert len(successes) == 2
    assert len(conflicts) == 3

    async with get_session_factory()() as db:
        db_rider = (await db.execute(select(Rider).where(Rider.id == rider["id"]))).scalar_one()
        assert db_rider.active_orders_count == 2
        assert db_rider.active_orders_count <= db_rider.capacity

        assigned_orders = (
            await db.execute(select(Order).where(Order.id.in_(order_ids), Order.rider_id == rider["id"]))
        ).scalars().all()
        assert len(assigned_orders) == 2


@pytest.mark.asyncio
async def test_g1_accept_after_timeout_rejected_and_moves_to_next_rider(client: AsyncClient):
    """
    Offer to Rider 1 expires -> Rider 1 tries to accept after timeout -> rejected with 409 OFFER_EXPIRED.
    Timeout handler expires offer and dispatches to Rider 2 -> Rider 2 accepts cleanly.
    """
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider_tokens = {r["id"]: r["token"] for r in actors["riders"]}

    order_id = await _create_ready_order(client, cust["token"], rest["id"], rest["token"])
    redis = await get_redis()

    async with get_session_factory()() as db:
        first_dispatch = await dispatch_order_job(db, redis, None, order_id)
    assert first_dispatch["status"] == "offer_created"
    first_offer_id = first_dispatch["offer_id"]
    first_rider_id = first_dispatch["rider_id"]

    # Force offer expiration in DB
    past = datetime.now(UTC) - timedelta(seconds=5)
    async with get_session_factory()() as db:
        await db.execute(
            update(OrderOffer).where(OrderOffer.id == first_offer_id).values(expires_at=past)
        )
        await db.commit()

    # Rider 1 tries to accept after timeout -> MUST fail with 409 OFFER_EXPIRED
    late_accept = await client.post(
        f"/api/riders/{first_rider_id}/offers/{first_offer_id}/accept",
        headers={"Authorization": f"Bearer {rider_tokens[first_rider_id]}"},
    )
    assert late_accept.status_code == 409
    assert late_accept.json()["error"]["code"] == "OFFER_EXPIRED"

    # Run timeout handler + re-dispatch -> must offer to the OTHER rider
    async with get_session_factory()() as db:
        await check_offer_timeout_job(db, redis, None, first_offer_id)
        second_dispatch = await dispatch_order_job(db, redis, None, order_id)

    assert second_dispatch["status"] == "offer_created"
    second_rider_id = second_dispatch["rider_id"]
    assert second_rider_id != first_rider_id

    # Rider 2 accepts successfully
    ok_accept = await client.post(
        f"/api/riders/{second_rider_id}/offers/{second_dispatch['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider_tokens[second_rider_id]}"},
    )
    assert ok_accept.status_code == 200
    assert ok_accept.json()["rider_id"] == second_rider_id


@pytest.mark.asyncio
async def test_g1_bonus_route_batching_assigns_two_compatible_orders_to_one_rider(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    o1 = await _create_ready_order(client, cust["token"], rest["id"], rest["token"], dropoff_lat=12.980, dropoff_lng=77.600)
    o2 = await _create_ready_order(client, cust["token"], rest["id"], rest["token"], dropoff_lat=12.982, dropoff_lng=77.601)

    redis = await get_redis()
    async with get_session_factory()() as db:
        d1 = await dispatch_order_job(db, redis, None, o1)
    r1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{d1['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert r1.status_code == 200

    async with get_session_factory()() as db:
        d2 = await dispatch_order_job(db, redis, None, o2)
    assert d2["status"] == "offer_created"
    assert d2["is_batched"] is True

    r2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{d2['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert r2.status_code == 200
    assert r2.json()["is_batched"] is True
    assert r2.json()["batch_group_id"] is not None
    assert r2.json()["rider_active_orders"] == 2
