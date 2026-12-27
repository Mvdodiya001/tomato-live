import json
import logging
import uuid
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from httpx import ASGITransport, AsyncClient
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app.config import get_settings
from app.database import close_db, get_session_factory
from app.logging_config import JsonLogFormatter
from app.main import create_app, seed_default_accounts
from app.models import OrderOffer
from app.redis_client import close_redis, get_redis
from app.services.dispatch import dispatch_order_job
from tests.conftest import sign_webhook


class _CaptureJsonHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.setFormatter(JsonLogFormatter())
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


async def _admin_token(client: AsyncClient) -> str:
    await seed_default_accounts()
    s = get_settings()
    r = await client.post("/api/auth/login", json={"email": s.admin_email, "password": s.admin_password})
    assert r.status_code == 200
    return r.json()["token"]


@pytest.mark.asyncio
async def test_sse_query_token_redacted_in_json_logs(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust, rest = actors["customers"][0], actors["restaurants"][0]
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 100.0},
        )
    ).json()

    handler = _CaptureJsonHandler()
    http_logger = logging.getLogger("tomato.http")
    http_logger.addHandler(handler)
    prev_level = http_logger.level
    http_logger.setLevel(logging.INFO)
    try:
        async with client.stream("GET", f"/api/orders/{order['id']}/track?token={cust['token']}&max_events=1") as resp:
            assert resp.status_code == 200
            body = await resp.aread()
            assert b"snapshot" in body

        # Also simulate an arbitrary log message containing the full URL with ?token=<jwt>
        http_logger.info(f"GET /api/orders/{order['id']}/track?token={cust['token']}&max_events=1")
    finally:
        http_logger.removeHandler(handler)
        http_logger.setLevel(prev_level)

    assert handler.lines
    combined = "\n".join(handler.lines)
    assert cust["token"] not in combined
    assert "[REDACTED]" in combined or "[REDACTED_JWT]" in combined


@pytest.mark.asyncio
async def test_xff_spoofing_and_fake_bearer_cannot_bypass_rate_limits(client: AsyncClient, monkeypatch):
    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.setenv("AUTH_RATE_LIMIT_PER_MINUTE", "3")
    monkeypatch.setenv("AI_SUPPORT_RATE_LIMIT_PER_MINUTE", "3")
    get_settings.cache_clear()
    try:
        redis = await get_redis()
        await redis.flushdb()

        # (a) Trusted proxy (127.0.0.1 default in ASGITransport): rotating LEFTMOST XFF cannot bypass
        for i in range(3):
            r = await client.post(
                "/api/auth/login",
                headers={"X-Forwarded-For": f"1.1.1.{i + 1}, 198.51.100.88"},
                json={"email": "nobody@test.local", "password": "wrongpassword"},
            )
            assert r.status_code == 401
        r4 = await client.post(
            "/api/auth/login",
            headers={"X-Forwarded-For": "1.1.1.99, 198.51.100.88"},
            json={"email": "nobody@test.local", "password": "wrongpassword"},
        )
        assert r4.status_code == 429

        # (b) Untrusted direct TCP peer: rotating single XFF is completely ignored
        untrusted_app = create_app()
        untrusted_transport = ASGITransport(app=untrusted_app, client=("198.51.100.99", 54321))
        async with AsyncClient(transport=untrusted_transport, base_url="http://test") as uc:
            for i in range(3):
                r = await uc.post(
                    "/api/auth/login",
                    headers={"X-Forwarded-For": f"9.9.9.{i + 1}"},
                    json={"email": "nobody@test.local", "password": "wrongpassword"},
                )
                assert r.status_code == 401
            r4_untrusted = await uc.post(
                "/api/auth/login",
                headers={"X-Forwarded-For": "9.9.9.250"},
                json={"email": "nobody@test.local", "password": "wrongpassword"},
            )
            assert r4_untrusted.status_code == 429

        # (c) Rotating fake Bearer tokens cannot bypass /api/auth/login or /api/support/ask limits
        for i in range(3):
            r = await client.post(
                "/api/auth/login",
                headers={
                    "X-Forwarded-For": "198.51.100.77",
                    "Authorization": f"Bearer fake-login-token-{i}-padding-bytes",
                },
                json={"email": "nobody@test.local", "password": "wrongpassword"},
            )
            assert r.status_code == 401
        r4_tok = await client.post(
            "/api/auth/login",
            headers={
                "X-Forwarded-For": "198.51.100.77",
                "Authorization": "Bearer fake-login-token-999-padding-bytes",
            },
            json={"email": "nobody@test.local", "password": "wrongpassword"},
        )
        assert r4_tok.status_code == 429

        for i in range(3):
            rs = await client.post(
                "/api/support/ask",
                headers={
                    "X-Forwarded-For": "198.51.100.66",
                    "Authorization": f"Bearer invalid-support-tok-{i}-padding",
                },
                json={"question": "Where is my order?"},
            )
            assert rs.status_code == 401
        rs4 = await client.post(
            "/api/support/ask",
            headers={
                "X-Forwarded-For": "198.51.100.66",
                "Authorization": "Bearer invalid-support-tok-999-padding",
            },
            json={"question": "Where is my order?"},
        )
        assert rs4.status_code == 429
    finally:
        monkeypatch.setenv("RATE_LIMIT_ENABLED", "false")
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_jwt_edge_cases_across_rest_sse_and_ws(client: AsyncClient):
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
            json={"restaurant_id": rest["id"], "total": 120.0},
        )
    ).json()["id"]

    settings = get_settings()
    now = datetime.now(UTC)

    alg_none = jwt.encode(
        {"sub": cust["id"], "role": "admin", "exp": int((now + timedelta(hours=1)).timestamp())},
        None,
        algorithm="none",
    )
    expired = jwt.encode(
        {"sub": cust["id"], "role": "customer", "exp": int((now - timedelta(minutes=5)).timestamp())},
        settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
    )
    wrong_secret = jwt.encode(
        {"sub": cust["id"], "role": "admin", "exp": int((now + timedelta(hours=1)).timestamp())},
        "wrong-secret-key",
        algorithm="HS256",
    )
    missing_exp = jwt.encode(
        {"sub": cust["id"], "role": "customer"},
        settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
    )
    # Valid signature from real customer token, but tampered payload flipping role -> admin
    import base64

    h_b64, p_b64, s_b64 = cust["token"].split(".")
    decoded_p = json.loads(base64.urlsafe_b64decode(p_b64 + "==").decode())
    decoded_p["role"] = "admin"
    tampered_role = f"{h_b64}." + base64.urlsafe_b64encode(json.dumps(decoded_p).encode()).decode().rstrip("=") + f".{s_b64}"

    bad_tokens = [alg_none, expired, wrong_secret, missing_exp, tampered_role]
    for tok in bad_tokens:
        r_rest = await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {tok}"})
        assert r_rest.status_code == 401
        r_admin = await client.get("/api/ops/delays", headers={"Authorization": f"Bearer {tok}"})
        assert r_admin.status_code == 401
        r_sse = await client.get(f"/api/orders/{order_id}/track?token={tok}")
        assert r_sse.status_code == 401

    # Verify the same bad tokens fail WebSocket handshake with 4401
    await close_redis()
    await close_db()
    try:
        app = create_app()
        with TestClient(app) as tc:
            for tok in bad_tokens:
                with pytest.raises(WebSocketDisconnect) as exc_info:
                    with tc.websocket_connect(f"/ws/orders/{order_id}/track?token={tok}"):
                        pass
                assert exc_info.value.code == 4401
    finally:
        await close_redis()
        await close_db()


@pytest.mark.asyncio
async def test_mass_assignment_bopla_and_eval_hook_gating(client: AsyncClient, monkeypatch):
    # Admin self-registration blocked
    reg_admin = await client.post(
        "/api/auth/register",
        json={"email": f"bopla-{uuid.uuid4().hex[:6]}@test.local", "password": "Password123!", "role": "admin", "name": "Bad"},
    )
    assert reg_admin.status_code == 403

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2},
        )
    ).json()
    cust, rest = actors["customers"][0], actors["restaurants"][0]

    # Tampered total != sum(items) rejected with 422
    tampered_total = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Lobster", "quantity": 1, "price": 500.0}],
            "total": 0.01,
        },
    )
    assert tampered_total.status_code == 422

    # Extra forbidden fields are ignored (payment_status stays PENDING, status stays PLACED)
    created = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Pizza", "quantity": 1, "price": 250.0}],
            "payment_status": "PAID",
            "status": "DELIVERED",
            "active_orders_count": 0,
        },
    )
    assert created.status_code == 201
    assert created.json()["payment_status"] == "PENDING"
    assert created.json()["status"] == "PLACED"
    assert created.json()["total"] == 250.0

    # Eval hook kill switch
    monkeypatch.setenv("ENABLE_EVAL_HOOKS", "false")
    get_settings.cache_clear()
    try:
        disabled = await client.post("/api/eval/actors", json={"riders": 1, "restaurants": 0, "customers": 0})
        assert disabled.status_code in (403, 404)
    finally:
        monkeypatch.setenv("ENABLE_EVAL_HOOKS", "true")
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_revoked_offer_immediately_loses_visibility(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    riders, rest, cust = actors["riders"], actors["restaurants"][0], actors["customers"][0]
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
        d1 = await dispatch_order_job(db, redis, None, order_id)
    r1 = next(r for r in riders if r["id"] == d1["rider_id"])

    # While PENDING, offered rider CAN read and track
    assert (await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {r1['token']}"})).status_code == 200
    assert (await client.get(f"/api/orders/{order_id}/track?max_events=1", headers={"Authorization": f"Bearer {r1['token']}"})).status_code == 200

    # After REJECT, rider immediately gets 403 on read & /track
    rej = await client.post(f"/api/riders/{r1['id']}/offers/{d1['offer_id']}/reject", headers={"Authorization": f"Bearer {r1['token']}"})
    assert rej.status_code == 200
    assert (await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {r1['token']}"})).status_code == 403
    assert (await client.get(f"/api/orders/{order_id}/track?max_events=1", headers={"Authorization": f"Bearer {r1['token']}"})).status_code == 403

    # Dispatch to rider 2, then expire offer -> immediately gets 403
    async with get_session_factory()() as db:
        d2 = await dispatch_order_job(db, redis, None, order_id)
    r2 = next(r for r in riders if r["id"] == d2["rider_id"])
    assert (await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {r2['token']}"})).status_code == 200
    async with get_session_factory()() as db:
        offer2 = await db.get(OrderOffer, d2["offer_id"])
        offer2.expires_at = datetime.now(UTC) - timedelta(seconds=1)
        await db.commit()
    assert (await client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {r2['token']}"})).status_code == 403
    assert (await client.get(f"/api/orders/{order_id}/track?max_events=1", headers={"Authorization": f"Bearer {r2['token']}"})).status_code == 403


@pytest.mark.asyncio
async def test_input_and_pagination_abuse(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]
    admin_tok = await _admin_token(client)

    # Pagination abuse on offers & ops delays
    assert (await client.get(f"/api/riders/{rider['id']}/offers?limit=999999", headers={"Authorization": f"Bearer {rider['token']}"})).status_code == 422
    assert (await client.get(f"/api/riders/{rider['id']}/offers?offset=999999999999", headers={"Authorization": f"Bearer {rider['token']}"})).status_code == 422
    assert (await client.get("/api/ops/delays?limit=999999", headers={"Authorization": f"Bearer {admin_tok}"})).status_code == 422
    assert (await client.get("/api/ops/delays?offset=999999999999", headers={"Authorization": f"Bearer {admin_tok}"})).status_code == 422

    # Negative total
    assert (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": -50.0},
        )
    ).status_code == 422

    # >100 items
    assert (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "items": [{"name": "x", "quantity": 1, "price": 1.0}] * 101},
        )
    ).status_code == 422

    # Oversized item extra JSONB (>4096 bytes)
    assert (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "items": [{"name": "x", "quantity": 1, "price": 10.0, "blob": "A" * 5000}]},
        )
    ).status_code == 422

    # Out-of-range lat & raw NaN lng
    assert (
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 999.0, "lng": 77.59},
        )
    ).status_code == 422
    nan_resp = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}", "Content-Type": "application/json"},
        content=b'{"lat": 12.97, "lng": NaN}',
    )
    assert nan_resp.status_code in (400, 422)
