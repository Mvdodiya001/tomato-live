import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import schemathesis
from httpx import AsyncClient

import app.services.dispatch as dispatch_mod
from app.database import get_session_factory
from app.main import create_app
from app.models import OrderOffer, Rider
from app.redis_client import get_redis
from app.services.dispatch import accept_offer_atomic, dispatch_order_job
from app.services.geo import RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY, sweep_offline_riders
from tests.conftest import sign_webhook


@pytest.mark.asyncio
async def test_exact_time_boundaries(client: AsyncClient, monkeypatch):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    r1, r2 = actors["riders"]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"]
    redis = await get_redis()

    # 1. Offer accept at expires_at - 10ms (200) vs expires_at + 10ms (409 OFFER_EXPIRED)
    o_ok = (await client.post("/api/orders", headers={"Authorization": f"Bearer {c1['token']}"}, json={"restaurant_id": rest["id"], "total": 100.0})).json()["id"]
    o_exp = (await client.post("/api/orders", headers={"Authorization": f"Bearer {c2['token']}"}, json={"restaurant_id": rest["id"], "total": 100.0})).json()["id"]
    for oid in (o_ok, o_exp):
        raw, sig = sign_webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 100.0}})
        await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
        await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})

    async with get_session_factory()() as db:
        d1 = await dispatch_order_job(db, redis, None, o_ok)
        d2 = await dispatch_order_job(db, redis, None, o_exp)
        offer1 = await db.get(OrderOffer, d1["offer_id"])
        offer2 = await db.get(OrderOffer, d2["offer_id"])
        exp1, exp2 = offer1.expires_at, offer2.expires_at

    # Accept at expires_at - 10ms -> succeeds
    monkeypatch.setattr(dispatch_mod, "_utcnow", lambda: exp1 - timedelta(milliseconds=10))
    async with get_session_factory()() as db:
        res_ok = await accept_offer_atomic(db, redis, d1["rider_id"], d1["offer_id"], None)
        assert res_ok["status"] == "ACCEPTED"

    # Accept at expires_at + 10ms -> rejected OFFER_EXPIRED
    monkeypatch.setattr(dispatch_mod, "_utcnow", lambda: exp2 + timedelta(milliseconds=10))
    from app.errors import AppError

    async with get_session_factory()() as db:
        with pytest.raises(AppError) as exc:
            await accept_offer_atomic(db, redis, d2["rider_id"], d2["offer_id"], None)
        assert exc.value.status_code == 409
        assert exc.value.code == "OFFER_EXPIRED"

    monkeypatch.setattr(dispatch_mod, "_utcnow", lambda: datetime.now(UTC))

    # 2. Rider offline sweep at 59s (stays online) vs 61s (swept offline)
    now_ts = time.time()
    await redis.zadd(RIDERS_LAST_SEEN_KEY, {r1["id"]: now_ts - 59.0, r2["id"]: now_ts - 61.0})
    async with get_session_factory()() as db:
        swept = await sweep_offline_riders(redis, db)
        assert r1["id"] not in swept
        assert r2["id"] in swept
        db_r1 = await db.get(Rider, r1["id"])
        db_r2 = await db.get(Rider, r2["id"])
        assert db_r1.is_online is True
        assert db_r2.is_online is False
    assert await redis.zscore(RIDERS_GEO_KEY, r1["id"]) is not None
    assert await redis.zscore(RIDERS_GEO_KEY, r2["id"]) is None

    # 3. Payment webhook replay boundary: +/-299s accepted vs +/-301s rejected
    base_ts = int(time.time())
    for offset, expected_status in [(-299, 200), (299, 200), (-301, 401), (301, 401)]:
        o_wh = (await client.post("/api/orders", headers={"Authorization": f"Bearer {c1['token']}"}, json={"restaurant_id": rest["id"], "total": 50.0})).json()["id"]
        raw, sig = sign_webhook(
            {"id": f"evt_b_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o_wh, "amount": 50.0}},
            timestamp=base_ts + offset,
        )
        resp = await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})
        assert resp.status_code == expected_status, f"Offset {offset}s expected {expected_status}, got {resp.status_code}"


def _assert_error_envelope(resp) -> None:
    assert resp.status_code < 500, f"Unexpected 5xx on {resp.request.method} {resp.request.url}: {resp.status_code} {resp.text}"
    if 400 <= resp.status_code < 500:
        data = resp.json()
        assert isinstance(data, dict) and "error" in data, f"Missing error envelope on {resp.status_code}: {resp.text}"
        err = data["error"]
        assert isinstance(err.get("code"), str) and err["code"]
        assert isinstance(err.get("message"), str)
        assert "details" in err


def test_schemathesis_openapi_contract_fuzzing():
    import app.database as db_mod
    import app.redis_client as redis_mod

    db_mod._engine = None
    db_mod._session_factory = None
    redis_mod._redis_client = None
    redis_mod._arq_pool = None
    try:
        app = create_app()
        from starlette.testclient import TestClient

        with TestClient(app) as tc:
            # Explicit null-byte probes (path, query, and JSON body)
            for resp in (
                tc.get("/api/orders/abc%00def"),
                tc.get("/api/dispatch/surge?lat=12%00.9"),
                tc.post("/api/auth/login", json={"email": "a\x00b@test.local", "password": "secret"}),
            ):
                _assert_error_envelope(resp)

            openapi_spec = tc.get("/openapi.json").json()
            schema = schemathesis.openapi.from_dict(openapi_spec)
            operations = list(schema.get_all_operations())
            assert len(operations) >= 15

            # Fuzz every HTTP operation discovered from /openapi.json
            for op_result in operations:
                op = op_result.ok()
                if op.path == "/api/orders/{order_id}/track":
                    # Bound SSE stream to 1 event so fuzzing never hangs
                    _assert_error_envelope(tc.get("/api/orders/fuzz-order/track?max_events=1"))
                    continue

                strategy = op.as_strategy()
                for _ in range(3):
                    try:
                        case = strategy.example()
                    except Exception:
                        break
                    # Avoid spawning massive eval actor batches during fuzzing
                    body = case.body
                    if op.path == "/api/eval/actors" and isinstance(body, dict):
                        body = {"riders": 0, "restaurants": 0, "customers": 0}
                    # Skip raw bytes/NotSet properly
                    kwargs: dict = {
                        "params": dict(case.query or {}),
                        "headers": {k: str(v) for k, v in (case.headers or {}).items()},
                    }
                    if body is not None and type(body).__name__ != "NotSet":
                        if isinstance(body, bytes | str):
                            kwargs["content"] = body
                        else:
                            kwargs["json"] = body
                    try:
                        resp = tc.request(case.method, case.formatted_path, **kwargs)
                    except (ValueError, UnicodeEncodeError):
                        # Client-side httpx header/URL encoding rejection before hitting ASGI app
                        continue
                    _assert_error_envelope(resp)
    finally:
        db_mod._engine = None
        db_mod._session_factory = None
        redis_mod._redis_client = None
        redis_mod._arq_pool = None
