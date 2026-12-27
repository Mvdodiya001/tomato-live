import asyncio
import json
import uuid

import pytest
import redis.exceptions
from httpx import AsyncClient
from sqlalchemy import func, select

from app.database import get_session_factory
from app.main import seed_default_accounts
from app.models import Order, OrderEvent, OrderOffer, Restaurant, Rider, User
from app.redis_client import get_redis
from app.services.dispatch import dispatch_order_job
from app.services.geo import RIDER_EXISTS_PREFIX, RIDER_ORDERS_PREFIX, is_rider_orders_cache_dirty
from app.worker import redispatch_stuck_orders_cron
from tests.conftest import sign_webhook


async def _setup_active_picked_up_order(client: AsyncClient) -> tuple[dict, dict, dict, dict]:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]

    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"chaos-{uuid.uuid4()}"},
            json={"restaurant_id": rest["id"], "total": 299.0, "dropoff_lat": 12.981, "dropoff_lng": 77.605},
        )
    ).json()

    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 299.0}})
    assert (await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})).status_code == 200
    assert (await client.post(f"/api/orders/{order['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})).status_code == 200

    redis = await get_redis()
    async with get_session_factory()() as db:
        disp = await dispatch_order_job(db, redis, None, order["id"])
        assert disp["status"] == "offer_created"

    acc = await client.post(f"/api/riders/{rider['id']}/offers/{disp['offer_id']}/accept", headers={"Authorization": f"Bearer {rider['token']}"})
    assert acc.status_code == 200
    pu = await client.post(f"/api/orders/{order['id']}/status", headers={"Authorization": f"Bearer {rider['token']}"}, json={"status": "PICKED_UP"})
    assert pu.status_code == 200
    return rider, rest, cust, order


@pytest.mark.asyncio
async def test_redis_flush_mid_delivery_rehydrates_and_resumes_eta_fanout(client: AsyncClient):
    rider, _rest, _cust, order = await _setup_active_picked_up_order(client)
    redis = await get_redis()

    # Simulate total Redis crash/restart (FLUSHDB)
    await redis.flushdb()
    assert await redis.exists(f"{RIDER_EXISTS_PREFIX}{rider['id']}") == 0
    assert await redis.exists(f"{RIDER_ORDERS_PREFIX}{rider['id']}") == 0

    pubsub = redis.pubsub()
    await pubsub.subscribe(f"order:track:{order['id']}")
    try:
        ping = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.976, "lng": 77.600, "speed_kmh": 24.0},
        )
        assert ping.status_code == 200
        assert ping.json()["broadcast_orders"] == 1
        assert await redis.exists(f"{RIDER_EXISTS_PREFIX}{rider['id']}") == 1
        assert await redis.hexists(f"{RIDER_ORDERS_PREFIX}{rider['id']}", order["id"])

        received = None
        for _ in range(20):
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)
            if msg and msg.get("type") == "message":
                received = json.loads(msg["data"])
                break
        assert received is not None
        assert received["event"] == "rider_location"
        assert received["eta_minutes"] > 0
        assert received["eta_seconds"] > 0
    finally:
        await pubsub.unsubscribe(f"order:track:{order['id']}")
        await pubsub.aclose()


@pytest.mark.asyncio
async def test_dual_write_drift_db_commits_and_reconciles_stale_cache(client: AsyncClient, monkeypatch):
    import app.routers.orders as orders_router

    # Case 1: DELIVERED while Redis remove_rider_active_order throws ConnectionError
    rider1, _rest1, _cust1, order1 = await _setup_active_picked_up_order(client)

    async def _boom_remove(*_args, **_kwargs):
        raise redis.exceptions.ConnectionError("Simulated Redis outage")

    monkeypatch.setattr(orders_router, "remove_rider_active_order", _boom_remove)
    done = await client.post(
        f"/api/orders/{order1['id']}/status",
        headers={"Authorization": f"Bearer {rider1['token']}"},
        json={"status": "DELIVERED"},
    )
    assert done.status_code == 200
    assert done.json()["status"] == "DELIVERED"
    assert is_rider_orders_cache_dirty(rider1["id"]) is True

    # Recover Redis & ping location -> dirty cache self-heals from Postgres
    redis_client = await get_redis()
    assert await redis_client.hexists(f"{RIDER_ORDERS_PREFIX}{rider1['id']}", order1["id"])
    ping1 = await client.post(
        f"/api/riders/{rider1['id']}/location",
        headers={"Authorization": f"Bearer {rider1['token']}"},
        json={"lat": 12.977, "lng": 77.601, "speed_kmh": 20.0},
    )
    assert ping1.status_code == 200
    assert ping1.json()["broadcast_orders"] == 0
    assert not await redis_client.hexists(f"{RIDER_ORDERS_PREFIX}{rider1['id']}", order1["id"])
    assert is_rider_orders_cache_dirty(rider1["id"]) is False

    # Case 2: CANCELLED while Redis remove_rider_active_order throws ConnectionError
    # Seed in an isolated zone so rider1 from Case 1 doesn't receive order2's offer
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 13.5, "lng": 77.5946}, "rider_capacity": 1},
        )
    ).json()
    rider2, rest2, cust2 = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    order2 = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust2['token']}"},
            json={"restaurant_id": rest2["id"], "total": 150.0},
        )
    ).json()
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order2["id"], "amount": 150.0}})
    await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
    await client.post(f"/api/orders/{order2['id']}/status", headers={"Authorization": f"Bearer {rest2['token']}"}, json={"status": "READY"})
    async with get_session_factory()() as db:
        disp2 = await dispatch_order_job(db, redis_client, None, order2["id"])
    assert (await client.post(f"/api/riders/{rider2['id']}/offers/{disp2['offer_id']}/accept", headers={"Authorization": f"Bearer {rider2['token']}"})).status_code == 200

    cancel = await client.post(
        f"/api/orders/{order2['id']}/status",
        headers={"Authorization": f"Bearer {rest2['token']}"},
        json={"status": "CANCELLED", "reason": "kitchen out of stock"},
    )
    assert cancel.status_code == 200
    assert cancel.json()["status"] == "CANCELLED"
    assert is_rider_orders_cache_dirty(rider2["id"]) is True

    ping2 = await client.post(
        f"/api/riders/{rider2['id']}/location",
        headers={"Authorization": f"Bearer {rider2['token']}"},
        json={"lat": 12.978, "lng": 77.602, "speed_kmh": 20.0},
    )
    assert ping2.status_code == 200
    assert ping2.json()["broadcast_orders"] == 0
    assert not await redis_client.hexists(f"{RIDER_ORDERS_PREFIX}{rider2['id']}", order2["id"])


@pytest.mark.asyncio
async def test_stuck_order_cron_concurrent_idempotency(client: AsyncClient):
    # Clear any unrelated READY orders from prior tests
    async with get_session_factory()() as db:
        stale = (await db.execute(select(Order).where(Order.status == "READY"))).scalars().all()
        for o in stale:
            o.status = "CANCELLED"
        await db.commit()

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 4, "restaurants": 1, "customers": 4, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 1},
        )
    ).json()
    rest = actors["restaurants"][0]
    order_ids: list[str] = []
    for cust in actors["customers"]:
        o = (
            await client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}"},
                json={"restaurant_id": rest["id"], "total": 200.0},
            )
        ).json()
        raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 200.0}})
        await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
        await client.post(f"/api/orders/{o['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
        order_ids.append(o["id"])

    redis_client = await get_redis()
    ctx = {"redis": redis_client, "arq_pool": None}
    await asyncio.gather(
        redispatch_stuck_orders_cron(ctx),
        redispatch_stuck_orders_cron(ctx),
    )

    async with get_session_factory()() as db:
        for oid in order_ids:
            pending_count = (
                await db.execute(
                    select(func.count(OrderOffer.id)).where(
                        OrderOffer.order_id == oid,
                        OrderOffer.status == "PENDING",
                    )
                )
            ).scalar_one()
            offer_sent_events = (
                await db.execute(
                    select(func.count(OrderEvent.id)).where(
                        OrderEvent.order_id == oid,
                        OrderEvent.event_type == "OFFER_SENT",
                    )
                )
            ).scalar_one()
            assert pending_count == 1, f"Order {oid} expected 1 PENDING offer, got {pending_count}"
            assert offer_sent_events == 1, f"Order {oid} expected 1 OFFER_SENT event, got {offer_sent_events}"


@pytest.mark.asyncio
async def test_multi_worker_startup_seed_race(client: AsyncClient):
    demo_emails = [
        "admin@tomato.demo",
        "customer@tomato.demo",
        "restaurant@tomato.demo",
        "rider@tomato.demo",
    ]
    async with get_session_factory()() as db:
        users = (await db.execute(select(User).where(User.email.in_(demo_emails)))).scalars().all()
        user_ids = [u.id for u in users]
        if user_ids:
            # Clean any referencing orders first if present
            orders = (
                await db.execute(
                    select(Order).where(
                        Order.customer_id.in_(user_ids)
                        | Order.restaurant_id.in_(user_ids)
                        | Order.rider_id.in_(user_ids)
                    )
                )
            ).scalars().all()
            for o in orders:
                await db.delete(o)
            await db.flush()
            for rid in user_ids:
                r = await db.get(Rider, rid)
                if r:
                    await db.delete(r)
                rest = await db.get(Restaurant, rid)
                if rest:
                    await db.delete(rest)
            await db.flush()
            for u in users:
                await db.delete(u)
            await db.commit()

    results = await asyncio.gather(*[seed_default_accounts() for _ in range(4)], return_exceptions=True)
    for res in results:
        assert not isinstance(res, Exception), f"seed_default_accounts crashed under race: {res}"

    async with get_session_factory()() as db:
        seeded = (await db.execute(select(User).where(User.email.in_(demo_emails)))).scalars().all()
        assert len(seeded) == 4
