import asyncio
import json
import math
import uuid

import pytest
from httpx import AsyncClient
from starlette.testclient import TestClient

from app.database import close_db, get_session_factory
from app.main import create_app
from app.redis_client import close_redis, get_redis
from app.services.dispatch import dispatch_order_job
from app.services.tracking import order_track_channel, subscribe_order_events
from tests.conftest import sign_webhook


@pytest.mark.asyncio
async def test_subscriber_cleanup_on_50_plus_abrupt_disconnects(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust, rest = actors["customers"][0], actors["restaurants"][0]
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 100.0},
        )
    ).json()["id"]

    redis = await get_redis()
    channel = order_track_channel(order_id)

    # 30 abruptly cancelled async SSE/PubSub subscribers
    async def _abrupt_sub() -> None:
        gen = subscribe_order_events(redis, order_id, keepalive_seconds=5.0)
        task = asyncio.create_task(gen.__anext__())
        await asyncio.sleep(0.03)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await gen.aclose()

    await asyncio.gather(*[_abrupt_sub() for _ in range(30)])

    # 30 WebSocket clients opening & immediately disconnecting
    await close_redis()
    await close_db()
    try:
        app = create_app()
        with TestClient(app) as tc:
            for _ in range(30):
                with tc.websocket_connect(f"/ws/orders/{order_id}/track?token={cust['token']}") as ws:
                    snap = ws.receive_json()
                    assert snap["event"] == "snapshot"
    finally:
        await close_redis()
        await close_db()

    # Check Redis PUBSUB NUMSUB returns 0 leaked subscriptions
    redis_after = await get_redis()
    await asyncio.sleep(0.2)
    numsub = await redis_after.pubsub_numsub(channel)
    count = dict(numsub).get(channel, 0)
    assert count == 0, f"Expected 0 leaked Redis Pub/Sub subscribers, got {count}"


@pytest.mark.asyncio
async def test_reconnect_state_catchup(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 220.0, "dropoff_lat": 12.982, "dropoff_lng": 77.606},
        )
    ).json()["id"]
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 220.0}})
    await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})

    # First SSE connect sees ACCEPTED
    async with client.stream(
        "GET",
        f"/api/orders/{order_id}/track?max_events=1",
        headers={"Authorization": f"Bearer {cust['token']}"},
    ) as stream1:
        text1 = (await stream1.aread()).decode()
        assert '"status": "ACCEPTED"' in text1

    # Advance while disconnected: ACCEPTED -> READY -> assigned -> ping -> PICKED_UP
    await client.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    redis = await get_redis()
    async with get_session_factory()() as db:
        disp = await dispatch_order_job(db, redis, None, order_id)
    assert (await client.post(f"/api/riders/{rider['id']}/offers/{disp['offer_id']}/accept", headers={"Authorization": f"Bearer {rider['token']}"})).status_code == 200
    assert (
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.975, "lng": 77.599, "speed_kmh": 25.0},
        )
    ).status_code == 200
    assert (await client.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {rider['token']}"}, json={"status": "PICKED_UP"})).status_code == 200

    # Reconnect SSE -> snapshot immediately reflects PICKED_UP, rider_id, coords & ETA
    async with client.stream(
        "GET",
        f"/api/orders/{order_id}/track?max_events=1",
        headers={"Authorization": f"Bearer {cust['token']}"},
    ) as stream2:
        raw2 = (await stream2.aread()).decode()
        data_line = next(line[6:] for line in raw2.splitlines() if line.startswith("data: "))
        snap = json.loads(data_line)
        assert snap["event"] == "snapshot"
        assert snap["status"] == "PICKED_UP"
        assert snap["rider_id"] == rider["id"]
        assert snap["lat"] == pytest.approx(12.975, abs=1e-4)
        assert snap["lng"] == pytest.approx(77.599, abs=1e-4)
        assert snap["eta_minutes"] > 0 and math.isfinite(snap["eta_minutes"])
        assert snap["eta_seconds"] > 0


@pytest.mark.asyncio
async def test_out_of_order_and_jittery_gps_pings(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 190.0, "dropoff_lat": 12.98, "dropoff_lng": 77.60},
        )
    ).json()["id"]
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 190.0}})
    await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
    await client.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    redis = await get_redis()
    async with get_session_factory()() as db:
        disp = await dispatch_order_job(db, redis, None, order_id)
    assert (await client.post(f"/api/riders/{rider['id']}/offers/{disp['offer_id']}/accept", headers={"Authorization": f"Bearer {rider['token']}"})).status_code == 200
    assert (await client.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {rider['token']}"}, json={"status": "PICKED_UP"})).status_code == 200

    jitter_pings = [
        {"lat": 12.98, "lng": 77.60, "speed_kmh": 0.0},
        {"lat": -12.98, "lng": -102.40, "speed_kmh": 150.0},  # antipodal jump
        {"lat": 12.971, "lng": 77.594, "speed_kmh": 5.0},
        {"lat": 89.999, "lng": 179.999, "speed_kmh": 120.0},
        {"lat": 12.979, "lng": 77.599, "speed_kmh": 30.0},
    ]

    pubsub = redis.pubsub()
    await pubsub.subscribe(order_track_channel(order_id))
    try:
        for p in jitter_pings:
            r = await client.post(
                f"/api/riders/{rider['id']}/location",
                headers={"Authorization": f"Bearer {rider['token']}"},
                json=p,
            )
            assert r.status_code == 200

        events = []
        for _ in range(30):
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.05)
            if msg and msg.get("type") == "message":
                events.append(json.loads(msg["data"]))
            if len(events) >= len(jitter_pings):
                break

        assert len(events) == len(jitter_pings)
        for ev in events:
            assert ev["eta_minutes"] is not None and math.isfinite(ev["eta_minutes"]) and ev["eta_minutes"] >= 0
            assert ev["eta_seconds"] is not None and math.isfinite(ev["eta_seconds"]) and ev["eta_seconds"] >= 0
    finally:
        await pubsub.unsubscribe(order_track_channel(order_id))
        await pubsub.aclose()
