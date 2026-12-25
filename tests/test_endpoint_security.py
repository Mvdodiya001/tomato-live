import asyncio
import json
import time
import uuid
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from fastapi.testclient import TestClient
from httpx import AsyncClient
from starlette.websockets import WebSocketDisconnect

from app.auth import create_access_token
from app.config import get_settings
from app.database import close_db, get_session_factory
from app.main import create_app, seed_default_accounts
from app.models import User
from app.redis_client import close_redis, get_redis
from app.services.dispatch import dispatch_order_job
from tests.conftest import sign_webhook

PROTECTED_ENDPOINTS = [
    ("GET", "/api/auth/me", None),
    ("POST", "/api/orders", {"restaurant_id": "r1", "total": 100.0}),
    ("GET", "/api/orders/nonexistent-id", None),
    ("POST", "/api/orders/nonexistent-id/status", {"status": "READY"}),
    ("GET", "/api/orders/nonexistent-id/track", None),
    ("POST", "/api/riders/r1/location", {"lat": 12.97, "lng": 77.59}),
    ("GET", "/api/riders/r1", None),
    ("GET", "/api/riders/r1/offers", None),
    ("POST", "/api/riders/r1/offers/o1/accept", None),
    ("POST", "/api/riders/r1/offers/o1/reject", None),
    ("POST", "/api/support/ask", {"order_id": "o1", "question": "Where?"}),
    ("GET", "/api/ops/delays", None),
]


def _make_expired_token(user_id: str, role: str = "customer") -> str:
    settings = get_settings()
    now = datetime.now(UTC)
    return jwt.encode(
        {
            "sub": user_id,
            "role": role,
            "email": "exp@test.local",
            "iat": int((now - timedelta(hours=2)).timestamp()),
            "exp": int((now - timedelta(hours=1)).timestamp()),
        },
        settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
    )


def _make_tampered_token(user_id: str, role: str = "customer") -> str:
    now = datetime.now(UTC)
    return jwt.encode(
        {
            "sub": user_id,
            "role": role,
            "email": "tampered@test.local",
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(hours=1)).timestamp()),
        },
        "completely-wrong-secret-key-for-testing",
        algorithm="HS256",
    )


async def _get_admin_token(client: AsyncClient) -> str:
    await seed_default_accounts()
    settings = get_settings()
    resp = await client.post(
        "/api/auth/login",
        json={"email": settings.admin_email, "password": settings.admin_password},
    )
    assert resp.status_code == 200
    return resp.json()["token"]


@pytest.mark.asyncio
@pytest.mark.parametrize("method,path,body", PROTECTED_ENDPOINTS)
async def test_all_protected_endpoints_reject_missing_and_invalid_tokens(
    client: AsyncClient, method: str, path: str, body: dict | None
):
    # 1. Missing Authorization header
    r_missing = await client.request(method, path, json=body)
    assert r_missing.status_code == 401
    assert r_missing.json()["error"]["code"] == "MISSING_TOKEN"
    assert "x-request-id" in r_missing.headers

    # 2. Tampered JWT signature
    tampered = _make_tampered_token(str(uuid.uuid4()))
    r_tampered = await client.request(
        method, path, json=body, headers={"Authorization": f"Bearer {tampered}"}
    )
    assert r_tampered.status_code == 401
    assert r_tampered.json()["error"]["code"] == "INVALID_TOKEN"

    # 3. Expired JWT
    expired = _make_expired_token(str(uuid.uuid4()))
    r_expired = await client.request(
        method, path, json=body, headers={"Authorization": f"Bearer {expired}"}
    )
    assert r_expired.status_code == 401
    assert r_expired.json()["error"]["code"] == "TOKEN_EXPIRED"

    # 4. Validly signed JWT for deleted/nonexistent user
    ghost = create_access_token(str(uuid.uuid4()), "customer", "ghost@test.local")
    r_ghost = await client.request(
        method, path, json=body, headers={"Authorization": f"Bearer {ghost}"}
    )
    assert r_ghost.status_code == 401
    assert r_ghost.json()["error"]["code"] == "USER_NOT_FOUND"


@pytest.mark.asyncio
async def test_auth_register_security_and_login_edge_cases(client: AsyncClient):
    # Cannot self-register as admin
    admin_attempt = await client.post(
        "/api/auth/register",
        json={
            "email": f"evil-{uuid.uuid4().hex[:6]}@test.local",
            "password": "Password123!",
            "role": "admin",
            "name": "Evil Admin",
        },
    )
    assert admin_attempt.status_code == 403
    assert admin_attempt.json()["error"]["code"] == "ADMIN_REGISTRATION_FORBIDDEN"

    # Bad email format & short password rejected
    bad_email = await client.post(
        "/api/auth/register",
        json={"email": "not-an-email", "password": "Password123!", "role": "customer", "name": "Bob"},
    )
    assert bad_email.status_code == 422

    sqli_email = await client.post(
        "/api/auth/register",
        json={"email": "' OR 1=1 --", "password": "Password123!", "role": "customer", "name": "SQLi"},
    )
    assert sqli_email.status_code == 422

    short_pw = await client.post(
        "/api/auth/register",
        json={"email": "short@test.local", "password": "123", "role": "customer", "name": "Short"},
    )
    assert short_pw.status_code == 422

    # Valid register never exposes password_hash
    email = f"safe-{uuid.uuid4().hex[:6]}@test.local"
    ok = await client.post(
        "/api/auth/register",
        json={"email": f"  {email.upper()}  ", "password": "Password123!", "role": "customer", "name": "Safe"},
    )
    assert ok.status_code == 201
    assert "password_hash" not in ok.json()
    assert "password" not in ok.json()

    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {ok.json()['token']}"})
    assert me.status_code == 200
    assert "password_hash" not in me.json()

    # Login against eval actor placeholder hash safely returns 401 (never 500)
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 0, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    async with get_session_factory()() as db:
        eval_user = (
            await db.get(User, actors["customers"][0]["id"])
        )
        assert eval_user is not None
        eval_email = eval_user.email

    eval_login = await client.post(
        "/api/auth/login",
        json={"email": eval_email, "password": "anything-at-all"},
    )
    assert eval_login.status_code == 401
    assert eval_login.json()["error"]["code"] == "INVALID_CREDENTIALS"


@pytest.mark.asyncio
async def test_eval_hooks_kill_switch_and_bounds(client: AsyncClient, monkeypatch):
    bad_bounds = await client.post(
        "/api/eval/actors",
        json={"riders": -1, "restaurants": 0, "customers": 0},
    )
    assert bad_bounds.status_code == 422

    monkeypatch.setenv("ENABLE_EVAL_HOOKS", "false")
    get_settings.cache_clear()
    try:
        disabled = await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0},
        )
        assert disabled.status_code == 403
        assert disabled.json()["error"]["code"] == "EVAL_HOOKS_DISABLED"
    finally:
        monkeypatch.setenv("ENABLE_EVAL_HOOKS", "true")
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_orders_idor_rbac_boundaries_and_scoped_idempotency(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 2, "customers": 2, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust_a, cust_b = actors["customers"]
    rest_a, rest_b = actors["restaurants"]
    rider_a, rider_b = actors["riders"]

    # Boundary validations
    bad_total = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_a['token']}"},
        json={"restaurant_id": rest_a["id"], "total": -10.0},
    )
    assert bad_total.status_code == 422

    long_idem = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_a['token']}", "Idempotency-Key": "k" * 205},
        json={"restaurant_id": rest_a["id"], "total": 100.0},
    )
    assert long_idem.status_code == 422

    # Same Idempotency-Key across two different customers must NOT leak Customer A's order
    shared_key = f"shared-{uuid.uuid4()}"
    oa = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_a['token']}", "Idempotency-Key": shared_key},
        json={"restaurant_id": rest_a["id"], "total": 150.0},
    )
    ob = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_b['token']}", "Idempotency-Key": shared_key},
        json={"restaurant_id": rest_a["id"], "total": 150.0},
    )
    assert oa.status_code == 201 and ob.status_code == 201
    assert oa.json()["id"] != ob.json()["id"]
    order_id = oa.json()["id"]

    # SQLi order_id safely returns 404
    sqli_get = await client.get(
        "/api/orders/' OR '1'='1",
        headers={"Authorization": f"Bearer {cust_a['token']}"},
    )
    assert sqli_get.status_code == 404

    # Cross-tenant IDOR checks on GET, SSE track, and AI support
    for bad_token in (cust_b["token"], rest_b["token"], rider_b["token"]):
        g = await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {bad_token}"})
        assert g.status_code == 403
        t = await client.get(f"/api/orders/{order_id}/track", headers={"Authorization": f"Bearer {bad_token}"})
        assert t.status_code == 403
        s = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {bad_token}"},
            json={"order_id": order_id, "question": "Where is it?"},
        )
        assert s.status_code == 403

    # Pay and mark READY with restaurant A; restaurant B must be blocked
    wh = {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 150.0}}
    raw, sig = sign_webhook(wh)
    assert (await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sig})).status_code == 200

    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rest_b['token']}"},
            json={"status": "READY"},
        )
    ).status_code == 403
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {cust_a['token']}"},
            json={"status": "READY"},
        )
    ).status_code == 403
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rest_a['token']}"},
            json={"status": "READY"},
        )
    ).status_code == 200

    # Customer cannot cancel READY order
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {cust_a['token']}"},
            json={"status": "CANCELLED"},
        )
    ).status_code == 403

    # Dispatch offer and verify rider cross-tenant IDOR across all 5 rider endpoints
    redis = await get_redis()
    async with get_session_factory()() as db:
        disp = await dispatch_order_job(db, redis, None, order_id)
    assert disp["status"] == "offer_created"
    offered_rider = disp["rider_id"]
    other_rider = rider_b if rider_a["id"] == offered_rider else rider_a
    offer_id = disp["offer_id"]

    assert (
        await client.get(f"/api/riders/{offered_rider}", headers={"Authorization": f"Bearer {other_rider['token']}"})
    ).status_code == 403
    assert (
        await client.post(
            f"/api/riders/{offered_rider}/location",
            headers={"Authorization": f"Bearer {other_rider['token']}"},
            json={"lat": 12.97, "lng": 77.59},
        )
    ).status_code == 403
    assert (
        await client.get(
            f"/api/riders/{offered_rider}/offers",
            headers={"Authorization": f"Bearer {other_rider['token']}"},
        )
    ).status_code == 403
    assert (
        await client.post(
            f"/api/riders/{offered_rider}/offers/{offer_id}/accept",
            headers={"Authorization": f"Bearer {other_rider['token']}"},
        )
    ).status_code == 403
    assert (
        await client.post(
            f"/api/riders/{offered_rider}/offers/{offer_id}/reject",
            headers={"Authorization": f"Bearer {other_rider['token']}"},
        )
    ).status_code == 403

    # Admin pinging nonexistent rider must return 404 (no phantom rider in Redis GEO)
    admin_token = await _get_admin_token(client)
    phantom = await client.post(
        f"/api/riders/{uuid.uuid4()}/location",
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"lat": 12.97, "lng": 77.59},
    )
    assert phantom.status_code == 404
    assert phantom.json()["error"]["code"] == "RIDER_NOT_FOUND"

    # GET /api/ops/delays is admin-only
    for tok in (cust_a["token"], rest_a["token"], rider_a["token"]):
        assert (await client.get("/api/ops/delays", headers={"Authorization": f"Bearer {tok}"})).status_code == 403
    ops_ok = await client.get("/api/ops/delays", headers={"Authorization": f"Bearer {admin_token}"})
    assert ops_ok.status_code == 200
    assert "delays" in ops_ok.json()


@pytest.mark.asyncio
async def test_webhook_tamper_replay_and_amount_mismatch_security(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {actors['customers'][0]['token']}"},
            json={"restaurant_id": actors["restaurants"][0]["id"], "total": 450.0},
        )
    ).json()

    # Missing header
    assert (await client.post("/api/payments/webhook", json={})).status_code == 401
    # Malformed header & non-integer timestamp
    assert (await client.post("/api/payments/webhook", content=b"{}", headers={"X-Signature": "garbage"})).status_code == 401
    assert (await client.post("/api/payments/webhook", content=b"{}", headers={"X-Signature": "t=abc,v1=deadbeef"})).status_code == 401

    wh = {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 450.0}}
    # 1-byte tampered body with valid signature for original body
    raw_ok, sig_ok = sign_webhook(wh)
    tampered = raw_ok.replace(b"450.0", b"451.0")
    assert (await client.post("/api/payments/webhook", content=tampered, headers={"Content-Type": "application/json", "X-Signature": sig_ok})).status_code == 401

    # Future timestamp replay (+900s)
    raw_fut, sig_fut = sign_webhook(wh, timestamp=int(time.time()) + 900)
    assert (await client.post("/api/payments/webhook", content=raw_fut, headers={"Content-Type": "application/json", "X-Signature": sig_fut})).status_code == 401

    # Malformed JSON with valid signature
    bad_json = b"{not-valid-json"
    ts = int(time.time())
    import hashlib
    import hmac
    bad_sig = hmac.new(b"whsec_aiopen_r2_test", f"{ts}.".encode() + bad_json, hashlib.sha256).hexdigest()
    assert (
        await client.post(
            "/api/payments/webhook",
            content=bad_json,
            headers={"Content-Type": "application/json", "X-Signature": f"t={ts},v1={bad_sig}"},
        )
    ).status_code == 400

    # Amount mismatch -> 409 AMOUNT_MISMATCH
    wrong_amt = {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 1.0}}
    raw_w, sig_w = sign_webhook(wrong_amt)
    r_mismatch = await client.post(
        "/api/payments/webhook",
        content=raw_w,
        headers={"Content-Type": "application/json", "X-Signature": sig_w},
    )
    assert r_mismatch.status_code == 409
    assert r_mismatch.json()["error"]["code"] == "AMOUNT_MISMATCH"

    # Surge query validation bounds
    assert (await client.get("/api/dispatch/surge?lat=999")).status_code == 422
    assert (await client.get("/api/dispatch/surge?radius_km=0")).status_code == 422


@pytest.mark.asyncio
async def test_rate_limit_per_real_ip_via_x_forwarded_for(client: AsyncClient, monkeypatch):
    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.setenv("AUTH_RATE_LIMIT_PER_MINUTE", "2")
    get_settings.cache_clear()
    try:
        # IP 1 sends 3 login requests -> 3rd gets 429
        for i in range(2):
            r = await client.post(
                "/api/auth/login",
                headers={"X-Forwarded-For": "203.0.113.10"},
                json={"email": "nobody@test.local", "password": "wrongpassword"},
            )
            assert r.status_code == 401, f"Attempt {i+1} should be 401"
        r3 = await client.post(
            "/api/auth/login",
            headers={"X-Forwarded-For": "203.0.113.10"},
            json={"email": "nobody@test.local", "password": "wrongpassword"},
        )
        assert r3.status_code == 429
        assert "retry-after" in r3.headers

        # IP 2 has its own separate bucket and is NOT blocked
        r_other = await client.post(
            "/api/auth/login",
            headers={"X-Forwarded-For": "203.0.113.20"},
            json={"email": "nobody@test.local", "password": "wrongpassword"},
        )
        assert r_other.status_code == 401
    finally:
        monkeypatch.setenv("RATE_LIMIT_ENABLED", "false")
        get_settings.cache_clear()


def test_websocket_security_rejections():
    asyncio.run(close_redis())
    asyncio.run(close_db())
    try:
        app = create_app()
        with TestClient(app) as tc:
            actors = tc.post(
                "/api/eval/actors",
                json={"riders": 0, "restaurants": 1, "customers": 2, "near": {"lat": 12.97, "lng": 77.59}},
            ).json()
            cust_a, cust_b = actors["customers"]
            order_id = tc.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust_a['token']}"},
                json={"restaurant_id": actors["restaurants"][0]["id"], "total": 100.0},
            ).json()["id"]

            # Missing token -> close 4401
            with pytest.raises(WebSocketDisconnect) as exc1:
                with tc.websocket_connect(f"/ws/orders/{order_id}/track"):
                    pass
            assert exc1.value.code == 4401

            # Invalid token -> close 4401
            with pytest.raises(WebSocketDisconnect) as exc2:
                with tc.websocket_connect(f"/ws/orders/{order_id}/track?token=bad.jwt.here"):
                    pass
            assert exc2.value.code == 4401

            # Cross-tenant IDOR -> close 4403
            with pytest.raises(WebSocketDisconnect) as exc3:
                with tc.websocket_connect(f"/ws/orders/{order_id}/track?token={cust_b['token']}"):
                    pass
            assert exc3.value.code == 4403

            # Unknown order -> close 4404
            with pytest.raises(WebSocketDisconnect) as exc4:
                with tc.websocket_connect(f"/ws/orders/{uuid.uuid4()}/track?token={cust_a['token']}"):
                    pass
            assert exc4.value.code == 4404

            # Sanity check valid connection sends snapshot
            with tc.websocket_connect(f"/ws/orders/{order_id}/track?token={cust_a['token']}") as ws:
                msg = json.loads(ws.receive_text())
                assert msg["event"] == "snapshot"
                assert msg["order_id"] == order_id
                assert "eta_seconds" in msg
    finally:
        asyncio.run(close_redis())
        asyncio.run(close_db())
