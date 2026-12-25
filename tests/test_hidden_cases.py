import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select, update

from app.config import get_settings
from app.database import get_session_factory
from app.main import seed_default_accounts
from app.models import Order, OrderOffer
from app.redis_client import get_redis
from app.services.dispatch import (
    check_offer_timeout_job,
    dispatch_order_job,
    redispatch_stuck_orders_job,
)
from tests.conftest import sign_webhook


async def _make_ready_order(client: AsyncClient, cust_tok: str, rest_id: str, rest_tok: str, total: float = 200.0) -> str:
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": f"hid-{uuid.uuid4()}"},
            json={"restaurant_id": rest_id, "total": total},
        )
    ).json()
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": total}})
    assert (await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order['id']}/status",
            headers={"Authorization": f"Bearer {rest_tok}"},
            json={"status": "READY"},
        )
    ).status_code == 200
    return order["id"]


@pytest.mark.asyncio
async def test_burst_dispatch_no_offer_pileup(client: AsyncClient):
    """10 READY orders + 5 riders (capacity=2) -> no rider ever holds > capacity live offers."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 5, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    order_ids = [await _make_ready_order(client, cust["token"], rest["id"], rest["token"]) for _ in range(10)]

    redis = await get_redis()
    created_offers = 0
    for oid in order_ids:
        async with get_session_factory()() as db:
            res = await dispatch_order_job(db, redis, None, oid)
            assert res["status"] == "offer_created"
            created_offers += 1
    assert created_offers == 10

    async with get_session_factory()() as db:
        rows = (
            await db.execute(
                select(OrderOffer.rider_id, func.count(OrderOffer.id))
                .where(
                    OrderOffer.status == "PENDING",
                    OrderOffer.order_id.in_(order_ids),
                )
                .group_by(OrderOffer.rider_id)
            )
        ).all()
        assert len(rows) == 5
        assert all(cnt == 2 for _, cnt in rows)


@pytest.mark.asyncio
async def test_capacity_reject_marks_offer_rejected_immediately(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 1},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    o1 = await _make_ready_order(client, cust["token"], rest["id"], rest["token"])
    o2 = await _make_ready_order(client, cust["token"], rest["id"], rest["token"])

    now = datetime.now(UTC) + timedelta(seconds=30)
    async with get_session_factory()() as db:
        off1 = OrderOffer(order_id=o1, rider_id=rider["id"], status="PENDING", attempt_number=1, expires_at=now)
        off2 = OrderOffer(order_id=o2, rider_id=rider["id"], status="PENDING", attempt_number=1, expires_at=now)
        db.add_all([off1, off2])
        await db.commit()
        off1_id, off2_id = off1.id, off2.id

    assert (await client.post(f"/api/riders/{rider['id']}/offers/{off1_id}/accept", headers={"Authorization": f"Bearer {rider['token']}"})).status_code == 200
    r2 = await client.post(f"/api/riders/{rider['id']}/offers/{off2_id}/accept", headers={"Authorization": f"Bearer {rider['token']}"})
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "RIDER_AT_CAPACITY"

    # Offer 2 is immediately marked REJECTED (no 30s stall)
    async with get_session_factory()() as db:
        db_off2 = await db.get(OrderOffer, off2_id)
        assert db_off2 is not None and db_off2.status == "REJECTED"


@pytest.mark.asyncio
async def test_stuck_ready_order_recovered_by_cron(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    order_id = await _make_ready_order(client, actors["customers"][0]["token"], actors["restaurants"][0]["id"], actors["restaurants"][0]["token"])

    # No riders online yet
    redis = await get_redis()
    async with get_session_factory()() as db:
        res1 = await dispatch_order_job(db, redis, None, order_id)
    assert res1["status"] == "no_riders_available"

    # Clear unrelated leftover READY orders from earlier tests in the shared DB
    # so the single newly-online rider deterministically picks up this stuck order
    async with get_session_factory()() as db:
        await db.execute(
            update(Order)
            .where(Order.status == "READY", Order.id != order_id)
            .values(status="CANCELLED")
        )
        await db.commit()

    # Later, a rider comes online -> cron recovers stuck order
    new_rider = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()["riders"][0]

    async with get_session_factory()() as db:
        count = await redispatch_stuck_orders_job(db, redis, None)
    assert count == 1

    offers = (await client.get(f"/api/riders/{new_rider['id']}/offers", headers={"Authorization": f"Bearer {new_rider['token']}"})).json()
    assert any(o["order_id"] == order_id for o in offers["offers"])


@pytest.mark.asyncio
async def test_all_riders_timed_out_cycles_back_and_reoffers(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    order_id = await _make_ready_order(client, actors["customers"][0]["token"], actors["restaurants"][0]["id"], actors["restaurants"][0]["token"])
    redis = await get_redis()
    past = datetime.now(UTC) - timedelta(seconds=5)

    # Attempt 1 & 2 both expire
    tried: list[str] = []
    for _ in range(2):
        async with get_session_factory()() as db:
            d = await dispatch_order_job(db, redis, None, order_id)
            assert d["status"] == "offer_created"
            tried.append(d["rider_id"])
            await db.execute(update(OrderOffer).where(OrderOffer.id == d["offer_id"]).values(expires_at=past))
            await db.commit()
            await check_offer_timeout_job(db, redis, None, d["offer_id"])

    # Attempt 3 must cycle back to the earlier rider instead of stranding
    async with get_session_factory()() as db:
        d3 = await dispatch_order_job(db, redis, None, order_id)
    assert d3["status"] == "offer_created"
    assert d3["rider_id"] == tried[0]


@pytest.mark.asyncio
async def test_reject_offer_and_offered_rider_can_view_order(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rider_tokens = {r["id"]: r["token"] for r in actors["riders"]}
    order_id = await _make_ready_order(client, actors["customers"][0]["token"], actors["restaurants"][0]["id"], actors["restaurants"][0]["token"])
    redis = await get_redis()

    async with get_session_factory()() as db:
        d1 = await dispatch_order_job(db, redis, None, order_id)
    r1_id = d1["rider_id"]

    # Offered rider CAN view order before accepting
    view = await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {rider_tokens[r1_id]}"})
    assert view.status_code == 200
    assert view.json()["id"] == order_id

    # Rider rejects offer -> immediately marks REJECTED
    rej = await client.post(
        f"/api/riders/{r1_id}/offers/{d1['offer_id']}/reject",
        headers={"Authorization": f"Bearer {rider_tokens[r1_id]}"},
    )
    assert rej.status_code == 200
    assert rej.json()["status"] == "REJECTED"

    # Next dispatch immediately chooses the other rider
    async with get_session_factory()() as db:
        d2 = await dispatch_order_job(db, redis, None, order_id)
    assert d2["status"] == "offer_created"
    assert d2["rider_id"] != r1_id


@pytest.mark.asyncio
async def test_aliases_multi_v1_uppercase_webhook_paise_and_eval_200(client: AsyncClient):
    # POST /api/eval/actors returns 200
    eval_resp = await client.post(
        "/api/eval/actors",
        json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
    )
    assert eval_resp.status_code == 200
    actors = eval_resp.json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Location ping with latitude/longitude aliases
    ping = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"latitude": 12.9722, "longitude": 77.5955},
    )
    assert ping.status_code == 200
    assert ping.json()["location"]["lat"] == 12.9722

    # Create order & pay with multi-v1 uppercase hex signature and paise amount (total * 100)
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 250.0},
        )
    ).json()["id"]
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 25000}})
    t_part, v1_part = sig.split(",", 1)
    v1_hex_upper = v1_part.split("=", 1)[1].upper()
    multi_sig = f"{t_part},v1=deadbeef00,v1={v1_hex_upper}"
    pay = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": multi_sig},
    )
    assert pay.status_code == 200
    assert pay.json()["order_status"] == "ACCEPTED"

    # AI support accepts message and query aliases
    for field in ("message", "query"):
        s = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"order_id": order_id, field: "Where is my order?"},
        )
        assert s.status_code == 200
        assert s.json()["grounded_status"] == "ACCEPTED"


@pytest.mark.asyncio
async def test_seeded_demo_accounts_login_cleanly(client: AsyncClient):
    await seed_default_accounts()
    settings = get_settings()
    for email, pw, role in [
        (settings.admin_email, settings.admin_password, "admin"),
        ("customer@tomato.demo", settings.demo_password, "customer"),
        ("restaurant@tomato.demo", settings.demo_password, "restaurant"),
        ("rider@tomato.demo", settings.demo_password, "rider"),
    ]:
        r = await client.post("/api/auth/login", json={"email": email, "password": pw})
        assert r.status_code == 200, f"Demo login failed for {email}: {r.text}"
        assert r.json()["role"] == role
