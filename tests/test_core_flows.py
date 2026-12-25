import asyncio
import json
import time
import uuid

import pytest
from httpx import AsyncClient

from app.database import get_session_factory
from app.redis_client import get_redis
from app.services.dispatch import dispatch_order_job
from app.services.geo import RIDER_ONLINE_PREFIX, find_nearest_online_riders, sweep_offline_riders
from tests.conftest import sign_webhook


@pytest.mark.asyncio
async def test_m1_auth_roles_validation_and_error_format(client: AsyncClient):
    # Invalid payload returns consistent error envelope
    bad_resp = await client.post("/api/auth/register", json={"email": "x"})
    assert bad_resp.status_code == 422
    body = bad_resp.json()
    assert "error" in body
    assert body["error"]["code"] == "VALIDATION_ERROR"

    # Register customer & restaurant
    cust_email = f"cust-{uuid.uuid4().hex[:6]}@test.local"
    rest_email = f"rest-{uuid.uuid4().hex[:6]}@test.local"
    c = await client.post(
        "/api/auth/register",
        json={"email": cust_email, "password": "password123", "role": "customer", "name": "Alice"},
    )
    assert c.status_code == 201
    c_token = c.json()["token"]

    r = await client.post(
        "/api/auth/register",
        json={"email": rest_email, "password": "password123", "role": "restaurant", "name": "Bistro"},
    )
    assert r.status_code == 201
    r_token = r.json()["token"]

    # Restaurant cannot place an order (RBAC)
    forb = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {r_token}", "Idempotency-Key": f"idem-{uuid.uuid4()}"},
        json={"restaurant_id": r.json()["id"], "total": 250.0},
    )
    assert forb.status_code == 403
    assert forb.json()["error"]["code"] == "FORBIDDEN_ROLE"

    # OpenAPI /docs is served
    docs = await client.get("/docs")
    assert docs.status_code == 200
    assert c_token


@pytest.mark.asyncio
async def test_m2_m6_idempotency_payment_webhook_and_state_machine(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    idem_key = f"order-key-{uuid.uuid4()}"
    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Biryani", "quantity": 2, "price": 225.0}],
        "dropoff_lat": 12.98,
        "dropoff_lng": 77.60,
    }

    # First creation
    resp1 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
        json=payload,
    )
    assert resp1.status_code == 201
    order = resp1.json()
    assert order["status"] == "PLACED"
    assert order["total"] == 450.0

    # Idempotent replay returns exact same order ID
    resp2 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
        json=payload,
    )
    assert resp2.status_code == 201
    assert resp2.json()["id"] == order["id"]
    assert resp2.headers.get("x-idempotent-replay") == "true"

    # Cannot accept before payment succeeds (M6)
    pre_pay = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert pre_pay.status_code == 409
    assert pre_pay.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Illegal transition PLACED -> READY rejected (M2)
    skip = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert skip.status_code == 409
    assert skip.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    # Forged webhook rejected
    wh_body = {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 450.0}}
    raw_bad, bad_sig = sign_webhook(wh_body, secret="wrong_secret")
    forged = await client.post(
        "/api/payments/webhook",
        content=raw_bad,
        headers={"Content-Type": "application/json", "X-Signature": bad_sig},
    )
    assert forged.status_code == 401
    assert forged.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # Stale timestamp replay rejected
    raw_old, old_sig = sign_webhook(wh_body, timestamp=int(time.time()) - 1000)
    stale = await client.post(
        "/api/payments/webhook",
        content=raw_old,
        headers={"Content-Type": "application/json", "X-Signature": old_sig},
    )
    assert stale.status_code == 401
    assert stale.json()["error"]["code"] == "WEBHOOK_REPLAY_REJECTED"

    # Valid signed webhook succeeds and moves order to ACCEPTED
    raw_ok, ok_sig = sign_webhook(wh_body)
    paid = await client.post(
        "/api/payments/webhook",
        content=raw_ok,
        headers={"Content-Type": "application/json", "X-Signature": ok_sig},
    )
    assert paid.status_code == 200
    assert paid.json()["order_status"] == "ACCEPTED"
    assert paid.json()["idempotent"] is False

    # Replaying exact same webhook event ID is idempotent
    replay_ok = await client.post(
        "/api/payments/webhook",
        content=raw_ok,
        headers={"Content-Type": "application/json", "X-Signature": ok_sig},
    )
    assert replay_ok.status_code == 200
    assert replay_ok.json()["idempotent"] is True

    # Transition ACCEPTED -> READY
    ready = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"

    # Run dispatch job directly (simulating arq worker)
    redis = await get_redis()
    async with get_session_factory()() as db:
        dispatch_res = await dispatch_order_job(db, redis, None, order["id"])
    assert dispatch_res["status"] == "offer_created"
    offer_id = dispatch_res["offer_id"]

    # Rider lists offers & accepts
    offers = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()
    assert len(offers["offers"]) == 1
    assert offers["offers"][0]["offer_id"] == offer_id

    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200
    assert acc.json()["rider_active_orders"] == 1

    # Rider marks PICKED_UP -> cannot cancel after PICKED_UP -> DELIVERED
    picked = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert picked.status_code == 200

    cancel_after_pickup = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "CANCELLED"},
    )
    assert cancel_after_pickup.status_code == 409

    delivered = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert delivered.status_code == 200
    assert delivered.json()["status"] == "DELIVERED"


@pytest.mark.asyncio
async def test_m3_location_ping_and_offline_detection(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rider = actors["riders"][0]

    ping = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9716, "lng": 77.5946, "speed_kmh": 25.0},
    )
    assert ping.status_code == 200
    assert ping.json()["location"]["online"] is True

    redis = await get_redis()
    nearby = await find_nearest_online_riders(redis, 12.9716, 77.5946, radius_km=5.0)
    assert any(rid == rider["id"] for rid, _ in nearby)

    # Simulate 60s silence by expiring online key & aging last_seen
    await redis.delete(f"{RIDER_ONLINE_PREFIX}{rider['id']}")
    await redis.zadd("riders:last_seen", {rider["id"]: time.time() - 120})

    nearby_after = await find_nearest_online_riders(redis, 12.9716, 77.5946, radius_km=5.0)
    assert not any(rid == rider["id"] for rid, _ in nearby_after)

    async with get_session_factory()() as db:
        swept = await sweep_offline_riders(redis, db)
    assert rider["id"] in swept


@pytest.mark.asyncio
async def test_m7_ai_support_grounded_and_delay_classification(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sup-{uuid.uuid4()}"},
            json={"restaurant_id": rest["id"], "total": 300.0},
        )
    ).json()

    # Ask before payment -> grounded_status must be PLACED, delay reason PAYMENT_PENDING
    ask1 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": order["id"], "question": "Where is my order and why is it late?"},
    )
    assert ask1.status_code == 200
    data1 = ask1.json()
    assert data1["grounded_status"] == "PLACED"
    assert data1["payment_status"] == "PENDING"
    assert data1["delay_classification"]["reason"] == "PAYMENT_PENDING"
    assert "get_order_details" in data1["tools_used"]
    assert "classify_delay_reason" in data1["tools_used"]
    assert "PLACED" in data1["answer"]


@pytest.mark.asyncio
async def test_m5_live_tracking_sse_and_bonus_surge(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sse-{uuid.uuid4()}"},
            json={"restaurant_id": rest["id"], "total": 180.0},
        )
    ).json()

    # Check surge endpoint works
    surge = await client.get("/api/dispatch/surge?lat=12.9716&lng=77.5946")
    assert surge.status_code == 200
    assert surge.json()["surge_multiplier"] >= 1.0

    # Open SSE stream and verify initial snapshot arrives with order_id & eta_minutes
    async with client.stream(
        "GET",
        f"/api/orders/{order['id']}/track?max_events=1",
        headers={"Authorization": f"Bearer {cust['token']}"},
    ) as stream:
        assert stream.status_code == 200
        assert "text/event-stream" in stream.headers.get("content-type", "")
        got_snapshot = False
        async for line in stream.aiter_lines():
            if line.startswith("data: "):
                payload = json.loads(line[6:])
                assert payload["order_id"] == order["id"]
                assert payload["status"] == "PLACED"
                assert payload["eta_minutes"] is not None
                got_snapshot = True
                break
        assert got_snapshot is True

