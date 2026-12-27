import asyncio
import hashlib
import hmac
import time
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select

from app.config import get_settings
from app.database import get_session_factory
from app.models import Order, OrderOffer, Rider
from app.redis_client import get_redis
from app.services.dispatch import dispatch_order_job
from app.services.geo import RIDER_ORDERS_PREFIX
from tests.conftest import sign_webhook


async def assert_global_invariants(rider_ids: list[str], order_ids: list[str]) -> None:
    """Reusable cross-store invariant verifier across PostgreSQL + Redis."""
    redis = await get_redis()
    async with get_session_factory()() as db:
        for rid in rider_ids:
            rider = await db.get(Rider, rid)
            assert rider is not None
            assert 0 <= rider.active_orders_count <= rider.capacity

            active_orders = (
                await db.execute(
                    select(Order.id).where(
                        Order.rider_id == rid,
                        Order.status.in_(["READY", "PICKED_UP"]),
                    )
                )
            ).scalars().all()
            assert rider.active_orders_count == len(active_orders), (
                f"Rider {rid}: counter={rider.active_orders_count} != actual={len(active_orders)}"
            )

            cached_ids = set(await redis.hkeys(f"{RIDER_ORDERS_PREFIX}{rid}"))
            assert cached_ids == set(active_orders), (
                f"Rider {rid}: Redis cache {cached_ids} != DB active orders {set(active_orders)}"
            )

        for oid in order_ids:
            order = await db.get(Order, oid)
            assert order is not None
            pending_cnt = (
                await db.execute(
                    select(func.count(OrderOffer.id)).where(
                        OrderOffer.order_id == oid,
                        OrderOffer.status == "PENDING",
                    )
                )
            ).scalar_one()
            assert pending_cnt <= 1, f"Order {oid} has {pending_cnt} PENDING offers!"
            if order.status in ("DELIVERED", "CANCELLED"):
                assert pending_cnt == 0, f"Terminal order {oid} still has PENDING offers!"


@pytest.mark.asyncio
async def test_payment_webhook_vs_customer_cancel_race(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    order_ids: list[str] = []

    for _ in range(5):
        order_id = (
            await client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}"},
                json={"restaurant_id": rest["id"], "total": 250.0},
            )
        ).json()["id"]
        order_ids.append(order_id)

        raw, sig = sign_webhook(
            {"id": f"evt_race_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 250.0}}
        )
        wh_resp, cancel_resp = await asyncio.gather(
            client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig}),
            client.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {cust['token']}"}, json={"status": "CANCELLED"}),
        )
        assert wh_resp.status_code == 200
        assert cancel_resp.status_code == 200

        final_order = (
            await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {cust['token']}"})
        ).json()
        assert final_order["status"] == "CANCELLED"
        assert final_order["rider_id"] is None

    await assert_global_invariants([rider["id"]], order_ids)


@pytest.mark.asyncio
async def test_batched_order_partial_cancellation(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 3, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    c1, c2, c3 = actors["customers"]
    redis = await get_redis()

    order_ids: list[str] = []
    for cust in (c1, c2):
        o = (
            await client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}"},
                json={"restaurant_id": rest["id"], "total": 200.0, "dropoff_lat": 12.980, "dropoff_lng": 77.600},
            )
        ).json()
        raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 200.0}})
        await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
        await client.post(f"/api/orders/{o['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
        async with get_session_factory()() as db:
            d = await dispatch_order_job(db, redis, None, o["id"])
            assert d["status"] == "offer_created" and d["rider_id"] == rider["id"]
        assert (await client.post(f"/api/riders/{rider['id']}/offers/{d['offer_id']}/accept", headers={"Authorization": f"Bearer {rider['token']}"})).status_code == 200
        order_ids.append(o["id"])

    o1_id, o2_id = order_ids
    # Move order 1 to PICKED_UP, cancel order 2 while READY
    assert (await client.post(f"/api/orders/{o1_id}/status", headers={"Authorization": f"Bearer {rider['token']}"}, json={"status": "PICKED_UP"})).status_code == 200
    assert (await client.post(f"/api/orders/{o2_id}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "CANCELLED"})).status_code == 200

    status_resp = (await client.get(f"/api/riders/{rider['id']}", headers={"Authorization": f"Bearer {rider['token']}"})).json()
    assert status_resp["active_orders"] == 1
    assert set(await redis.hkeys(f"{RIDER_ORDERS_PREFIX}{rider['id']}")) == {o1_id}

    # Rider is now eligible for a 3rd READY order
    o3 = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {c3['token']}"},
            json={"restaurant_id": rest["id"], "total": 200.0, "dropoff_lat": 12.980, "dropoff_lng": 77.600},
        )
    ).json()
    raw3, sig3 = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o3["id"], "amount": 200.0}})
    await client.post("/api/payments/webhook", content=raw3, headers={"Content-Type": "application/json", "X-Signature": sig3})
    await client.post(f"/api/orders/{o3['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    async with get_session_factory()() as db:
        d3 = await dispatch_order_job(db, redis, None, o3["id"])
        assert d3["status"] == "offer_created" and d3["rider_id"] == rider["id"]
    order_ids.append(o3["id"])

    await assert_global_invariants([rider["id"]], order_ids)


@pytest.mark.asyncio
async def test_webhook_and_idempotency_edge_cases(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 2, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"]

    # Two DIFFERENT customers using the exact same Idempotency-Key -> both succeed with distinct orders
    shared_key = f"shared-{uuid.uuid4().hex}"
    o1 = await client.post("/api/orders", headers={"Authorization": f"Bearer {c1['token']}", "Idempotency-Key": shared_key}, json={"restaurant_id": rest["id"], "total": 300.0})
    o2 = await client.post("/api/orders", headers={"Authorization": f"Bearer {c2['token']}", "Idempotency-Key": shared_key}, json={"restaurant_id": rest["id"], "total": 300.0})
    assert o1.status_code == 201 and o2.status_code == 201
    o1_id, o2_id = o1.json()["id"], o2.json()["id"]
    assert o1_id != o2_id

    # Concurrent identical webhook event_id -> exactly 1 non-idempotent winner
    raw_ok, sig_ok = sign_webhook({"id": f"evt_dup_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o1_id, "amount": 300.0}})
    wh_resps = await asyncio.gather(
        *[
            client.post("/api/payments/webhook", content=raw_ok, headers={"Content-Type": "application/json", "X-Signature": sig_ok})
            for _ in range(4)
        ]
    )
    assert all(r.status_code == 200 for r in wh_resps)
    assert sum(1 for r in wh_resps if r.json().get("idempotent") is False) == 1

    # Future timestamp (now + 400s) rejected with 401
    raw_fut, sig_fut = sign_webhook(
        {"id": f"evt_fut_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o2_id, "amount": 300.0}},
        timestamp=int(time.time()) + 400,
    )
    assert (await client.post("/api/payments/webhook", content=raw_fut, headers={"Content-Type": "application/json", "X-Signature": sig_fut})).status_code == 401

    secret = get_settings().payment_webhook_secret.encode("utf-8")
    now_ts = int(time.time())

    # Empty body validly signed -> 400 INVALID_WEBHOOK_PAYLOAD
    empty_sig = hmac.new(secret, f"{now_ts}.".encode(), hashlib.sha256).hexdigest()
    empty_resp = await client.post("/api/payments/webhook", content=b"", headers={"Content-Type": "application/json", "X-Signature": f"t={now_ts},v1={empty_sig}"})
    assert empty_resp.status_code == 400

    # Invalid UTF-8 body validly signed -> 400 INVALID_WEBHOOK_PAYLOAD
    bad_utf8 = b"\xff\xfe\x00"
    utf8_sig = hmac.new(secret, f"{now_ts}.".encode() + bad_utf8, hashlib.sha256).hexdigest()
    utf8_resp = await client.post("/api/payments/webhook", content=bad_utf8, headers={"Content-Type": "application/json", "X-Signature": f"t={now_ts},v1={utf8_sig}"})
    assert utf8_resp.status_code == 400

    await assert_global_invariants([], [o1_id, o2_id])
