import asyncio
import math
import time
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy.exc import TimeoutError as SATimeoutError

from app.database import get_db


def _p99(vals: list[float]) -> float:
    s = sorted(vals)
    idx = max(0, min(len(s) - 1, math.ceil(0.99 * len(s)) - 1))
    return s[idx]


@pytest.mark.asyncio
async def test_argon2id_threadpool_non_blocking_under_concurrent_logins(client: AsyncClient):
    email = f"perf-{uuid.uuid4().hex[:8]}@test.local"
    password = "StrongArgonPassword123!"
    reg = await client.post(
        "/api/auth/register",
        json={"email": email, "password": password, "role": "customer", "name": "Perf User"},
    )
    assert reg.status_code == 201

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rider = actors["riders"][0]

    login_tasks = [
        asyncio.create_task(client.post("/api/auth/login", json={"email": email, "password": password}))
        for _ in range(15)
    ]

    ping_latencies_ms: list[float] = []
    for i in range(20):
        t0 = time.perf_counter()
        p = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.971 + i * 0.0001, "lng": 77.594, "speed_kmh": 22.0},
        )
        ping_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        assert p.status_code == 200
        await asyncio.sleep(0.005)

    login_resps = await asyncio.gather(*login_tasks)
    assert all(r.status_code == 200 for r in login_resps)
    sorted_ms = sorted(ping_latencies_ms)
    p50_ms = sorted_ms[len(sorted_ms) // 2]
    p99_ms = _p99(ping_latencies_ms)
    # Offloaded Argon2id keeps location pings responsive even on 2-vCPU CI runners
    assert p50_ms < 200.0, f"Event loop blocked! Location ping p50={p50_ms:.2f}ms"
    assert p99_ms < 750.0, f"Event loop blocked! Location ping p99={p99_ms:.2f}ms"


@pytest.mark.asyncio
async def test_db_timeout_and_pool_exhaustion_error_envelope(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust = actors["customers"][0]
    app = client._transport.app  # type: ignore[attr-defined]

    async def _timeout_db():
        raise SATimeoutError("QueuePool limit of size 15 overflow 15 reached, connection timed out")
        yield  # pragma: no cover

    app.dependency_overrides[get_db] = _timeout_db
    try:
        resp = await client.get(
            f"/api/orders/{uuid.uuid4()}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        assert resp.status_code == 503
        assert "x-request-id" in resp.headers
        body = resp.json()
        assert body["error"]["code"] == "DATABASE_TIMEOUT"
        assert "message" in body["error"]
        assert "details" in body["error"]
        assert "Traceback" not in resp.text
        assert "SELECT " not in resp.text
    finally:
        app.dependency_overrides.clear()
