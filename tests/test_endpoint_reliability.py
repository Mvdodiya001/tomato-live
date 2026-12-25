import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from httpx import AsyncClient
from sqlalchemy import func, select

from app.config import get_settings
from app.database import close_db, get_session_factory
from app.main import create_app
from app.models import Order, OrderEvent, ProcessedWebhook, Rider
from app.redis_client import close_redis, get_redis
from app.services.ai_support import llm_circuit_breaker
from app.services.dispatch import dispatch_order_job, redispatch_stuck_orders_job
from app.services.geo import RIDER_DBSYNC_PREFIX, RIDER_ONLINE_PREFIX
from tests.conftest import sign_webhook


@pytest.mark.asyncio
async def test_concurrent_duplicate_registration_returns_409_not_500(client: AsyncClient):
    email = f"dup-race-{uuid.uuid4().hex[:6]}@test.local"
    payload = {"email": email, "password": "Password123!", "role": "customer", "name": "Racer"}
    responses = await asyncio.gather(*[client.post("/api/auth/register", json=payload) for _ in range(5)])
    codes = sorted(r.status_code for r in responses)
    assert codes == [201, 409, 409, 409, 409]


@pytest.mark.asyncio
async def test_concurrent_idempotent_order_creation_race(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    idem = f"race-idem-{uuid.uuid4()}"
    body = {"restaurant_id": rest["id"], "total": 275.0}

    resps = await asyncio.gather(
        *[
            client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem},
                json=body,
            )
            for _ in range(10)
        ]
    )
    assert all(r.status_code == 201 for r in resps)
    order_ids = {r.json()["id"] for r in resps}
    assert len(order_ids) == 1

    # Reusing key with altered payload -> 409 conflict
    conflict = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem},
        json={"restaurant_id": rest["id"], "total": 999.0},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"


@pytest.mark.asyncio
async def test_concurrent_payment_webhook_race(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {actors['customers'][0]['token']}"},
            json={"restaurant_id": actors["restaurants"][0]["id"], "total": 350.0},
        )
    ).json()["id"]

    wh = {"id": f"evt_race_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 350.0}}
    raw, sig = sign_webhook(wh)
    resps = await asyncio.gather(
        *[
            client.post(
                "/api/payments/webhook",
                content=raw,
                headers={"Content-Type": "application/json", "X-Signature": sig},
            )
            for _ in range(10)
        ]
    )
    assert all(r.status_code == 200 for r in resps)
    fresh = [r for r in resps if r.json()["idempotent"] is False]
    replays = [r for r in resps if r.json()["idempotent"] is True]
    assert len(fresh) == 1
    assert len(replays) == 9

    async with get_session_factory()() as db:
        cnt = (
            await db.execute(
                select(func.count(OrderEvent.id)).where(
                    OrderEvent.order_id == order_id,
                    OrderEvent.event_type == "PAYMENT_SUCCEEDED",
                )
            )
        ).scalar_one()
        assert cnt == 1


@pytest.mark.asyncio
async def test_webhook_edge_states_failed_cancelled_and_unknown_order(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    # 1. payment.failed leaves order PLACED
    o1 = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 120.0},
        )
    ).json()["id"]
    raw_f, sig_f = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.failed", "data": {"order_id": o1}})
    rf = await client.post("/api/payments/webhook", content=raw_f, headers={"Content-Type": "application/json", "X-Signature": sig_f})
    assert rf.status_code == 200
    assert rf.json()["order_status"] == "PLACED"
    assert rf.json()["payment_status"] == "FAILED"

    # 2. payment.succeeded on CANCELLED order does NOT resurrect it
    o2 = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 200.0},
        )
    ).json()["id"]
    assert (
        await client.post(
            f"/api/orders/{o2}/status",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"status": "CANCELLED"},
        )
    ).status_code == 200
    raw_c, sig_c = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o2, "amount": 200.0}})
    rc = await client.post("/api/payments/webhook", content=raw_c, headers={"Content-Type": "application/json", "X-Signature": sig_c})
    assert rc.status_code == 200
    assert rc.json()["order_status"] == "CANCELLED"

    # 3. Unknown order returns 404 and rolls back processed_webhooks
    missing_evt = f"evt_missing_{uuid.uuid4().hex}"
    raw_m, sig_m = sign_webhook({"id": missing_evt, "type": "payment.succeeded", "data": {"order_id": str(uuid.uuid4()), "amount": 100.0}})
    rm = await client.post("/api/payments/webhook", content=raw_m, headers={"Content-Type": "application/json", "X-Signature": sig_m})
    assert rm.status_code == 404
    async with get_session_factory()() as db:
        assert await db.get(ProcessedWebhook, missing_evt) is None


@pytest.mark.asyncio
async def test_concurrent_status_transitions_never_double_decrement_capacity(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 180.0},
        )
    ).json()["id"]
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 180.0}})
    await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
    await client.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    redis = await get_redis()
    async with get_session_factory()() as db:
        disp = await dispatch_order_job(db, redis, None, order_id)
    assert (
        await client.post(
            f"/api/riders/{rider['id']}/offers/{disp['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "PICKED_UP"},
        )
    ).status_code == 200

    # Fire 5 parallel DELIVERED calls -> exactly 1 succeeds, active_orders_count == 0 (never negative)
    resps = await asyncio.gather(
        *[
            client.post(
                f"/api/orders/{order_id}/status",
                headers={"Authorization": f"Bearer {rider['token']}"},
                json={"status": "DELIVERED"},
            )
            for _ in range(5)
        ]
    )
    assert sum(1 for r in resps if r.status_code == 200) == 1
    assert sum(1 for r in resps if r.status_code == 409) == 4
    async with get_session_factory()() as db:
        db_rider = await db.get(Rider, rider["id"])
        assert db_rider is not None and db_rider.active_orders_count == 0


@pytest.mark.asyncio
async def test_status_transition_resilient_to_transient_redis_error(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {actors['customers'][0]['token']}"},
            json={"restaurant_id": actors["restaurants"][0]["id"], "total": 220.0},
        )
    ).json()["id"]
    raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 220.0}})
    await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})

    # Simulate transient Redis/arq enqueue outage during READY transition
    with patch("app.routers.orders.get_arq_pool", side_effect=RuntimeError("redis down")):
        ready = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {actors['restaurants'][0]['token']}"},
            json={"status": "READY"},
        )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"

    # Stuck-order recovery cron picks it up once Redis is back
    redis = await get_redis()
    async with get_session_factory()() as db:
        recovered = await redispatch_stuck_orders_job(db, redis, None)
        assert recovered >= 1
        order = await db.get(Order, order_id)
        assert order is not None and order.status == "READY"


@pytest.mark.asyncio
async def test_readiness_probe_returns_503_when_redis_degraded(client: AsyncClient):
    fake_redis = MagicMock()
    fake_redis.ping = AsyncMock(side_effect=ConnectionError("redis unreachable"))
    with patch("app.routers.dispatch.get_redis", return_value=fake_redis):
        ready = await client.get("/api/health/ready")
    assert ready.status_code == 503
    assert ready.json()["status"] == "degraded"
    assert ready.json()["checks"]["redis"] == "unavailable"

    live = await client.get("/api/health/live")
    assert live.status_code == 200


@pytest.mark.asyncio
async def test_location_hot_path_throttles_db_writes_and_rider_status_flips_offline(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rider = actors["riders"][0]
    redis = await get_redis()
    await redis.delete(f"{RIDER_DBSYNC_PREFIX}{rider['id']}")

    # 5 rapid pings -> only the FIRST should sync Postgres (db_synced=True)
    sync_flags = []
    for i in range(5):
        p = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.971 + i * 0.0001, "lng": 77.594, "speed_kmh": 24.0},
        )
        assert p.status_code == 200
        sync_flags.append(p.json()["db_synced"])
    assert sync_flags.count(True) == 1
    assert sync_flags.count(False) == 4

    # GET /api/riders/{id} shows online=True
    s_on = await client.get(f"/api/riders/{rider['id']}", headers={"Authorization": f"Bearer {rider['token']}"})
    assert s_on.status_code == 200
    assert s_on.json()["online"] is True

    # Expire online heartbeat -> GET /api/riders/{id} reflects online=False
    await redis.delete(f"{RIDER_ONLINE_PREFIX}{rider['id']}")
    s_off = await client.get(f"/api/riders/{rider['id']}", headers={"Authorization": f"Bearer {rider['token']}"})
    assert s_off.status_code == 200
    assert s_off.json()["online"] is False


@pytest.mark.asyncio
async def test_ai_support_retries_and_opens_circuit_breaker_on_llm_outage(client: AsyncClient, monkeypatch):
    monkeypatch.setenv("LLM_API_KEY", "fake-test-key")
    monkeypatch.setenv("CIRCUIT_BREAKER_FAILURE_THRESHOLD", "1")
    get_settings.cache_clear()
    llm_circuit_breaker.record_success()
    try:
        actors = (
            await client.post(
                "/api/eval/actors",
                json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
            )
        ).json()
        cust = actors["customers"][0]
        order_id = (
            await client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}"},
                json={"restaurant_id": actors["restaurants"][0]["id"], "total": 199.0},
            )
        ).json()["id"]

        fake_client = MagicMock()
        fake_client.chat.completions.create = AsyncMock(side_effect=RuntimeError("upstream 503"))
        with patch("app.services.ai_support.AsyncOpenAI", return_value=fake_client):
            resp = await client.post(
                "/api/support/ask",
                headers={"Authorization": f"Bearer {cust['token']}"},
                json={"order_id": order_id, "question": "Where is my order?"},
            )
        assert resp.status_code == 200
        assert resp.json()["grounded_status"] == "PLACED"
        assert resp.json()["model_used"] == "grounded-tool-synthesizer"
        assert fake_client.chat.completions.create.await_count == 3
        assert llm_circuit_breaker.is_open() is True
    finally:
        llm_circuit_breaker.record_success()
        monkeypatch.delenv("LLM_API_KEY", raising=False)
        get_settings.cache_clear()


def test_websocket_live_tracking_receives_snapshot_and_location_push():
    asyncio.run(close_redis())
    asyncio.run(close_db())
    try:
        app = create_app()
        with TestClient(app) as tc:
            actors = tc.post(
                "/api/eval/actors",
                json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
            ).json()
            cust = actors["customers"][0]
            rest = actors["restaurants"][0]
            rider = actors["riders"][0]

            order_id = tc.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}"},
                json={"restaurant_id": rest["id"], "total": 250.0, "dropoff_lat": 12.982, "dropoff_lng": 77.605},
            ).json()["id"]
            raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 250.0}})
            tc.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
            tc.post(f"/api/orders/{order_id}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

            async def _dispatch_and_get_offer():
                r = await get_redis()
                async with get_session_factory()() as db:
                    return await dispatch_order_job(db, r, None, order_id)

            disp = tc.portal.call(_dispatch_and_get_offer)
            assert tc.post(
                f"/api/riders/{rider['id']}/offers/{disp['offer_id']}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            ).status_code == 200

            with tc.websocket_connect(f"/ws/orders/{order_id}/track?token={cust['token']}") as ws:
                snap = ws.receive_json()
                assert snap["event"] == "snapshot"
                assert snap["rider_id"] == rider["id"]

                ping = tc.post(
                    f"/api/riders/{rider['id']}/location",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"lat": 12.9760, "lng": 77.5990, "speed_kmh": 25.0},
                )
                assert ping.status_code == 200

                loc_event = ws.receive_json()
                assert loc_event["event"] == "rider_location"
                assert loc_event["lat"] == 12.9760
                assert loc_event["lng"] == 77.5990
                assert loc_event["eta_minutes"] is not None
                assert loc_event["eta_seconds"] is not None
    finally:
        asyncio.run(close_redis())
        asyncio.run(close_db())
