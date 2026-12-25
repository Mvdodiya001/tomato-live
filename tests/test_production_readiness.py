import uuid

import bcrypt
import pytest
from httpx import AsyncClient

from app.auth import hash_password, verify_password
from app.logging_config import redact_sensitive
from app.services.ai_support import LLMCircuitBreaker


def test_argon2id_hashing_and_legacy_bcrypt_compatibility():
    hashed = hash_password("SuperSecret123!")
    assert hashed.startswith("$argon2id$")
    assert verify_password("SuperSecret123!", hashed) is True
    assert verify_password("WrongPassword!", hashed) is False

    # Verify backward compatibility with legacy bcrypt hashes
    legacy_bcrypt = bcrypt.hashpw(b"OldPass456!", bcrypt.gensalt()).decode()
    assert verify_password("OldPass456!", legacy_bcrypt) is True
    assert verify_password("WrongPass!", legacy_bcrypt) is False


def test_structured_log_secret_redaction():
    raw = {
        "user": "alice",
        "password": "plain-password",
        "nested": {"authorization": "Bearer secret-jwt", "x-signature": "t=1,v1=abc", "safe": 42},
    }
    scrubbed = redact_sensitive(raw)
    assert scrubbed["password"] == "[REDACTED]"
    assert scrubbed["nested"]["authorization"] == "[REDACTED]"
    assert scrubbed["nested"]["x-signature"] == "[REDACTED]"
    assert scrubbed["nested"]["safe"] == 42


def test_llm_circuit_breaker_opens_and_recovers():
    cb = LLMCircuitBreaker()
    assert cb.is_open() is False
    cb.record_failure(threshold=2, recovery_seconds=60)
    assert cb.is_open() is False
    cb.record_failure(threshold=2, recovery_seconds=60)
    assert cb.is_open() is True
    cb.record_success()
    assert cb.is_open() is False


@pytest.mark.asyncio
async def test_health_probes_metrics_request_id_and_gzip(client: AsyncClient):
    live = await client.get("/api/health/live")
    assert live.status_code == 200
    assert live.json()["status"] == "alive"
    assert "x-request-id" in live.headers

    ready = await client.get("/api/health/ready")
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"
    assert ready.json()["checks"] == {"database": "ok", "redis": "ok"}

    # OpenAPI schema is large enough to trigger SafeGZipMiddleware
    openapi = await client.get("/openapi.json", headers={"Accept-Encoding": "gzip"})
    assert openapi.status_code == 200
    assert openapi.headers.get("content-encoding") == "gzip"

    metrics = await client.get("/api/metrics")
    assert metrics.status_code == 200
    data = metrics.json()
    assert data["total_requests"] >= 3
    assert "p95" in data["latency_ms"]


@pytest.mark.asyncio
async def test_rider_offers_pagination(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rider = actors["riders"][0]

    resp = await client.get(
        f"/api/riders/{rider['id']}/offers?limit=10&offset=0",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"offers": []}

    # Out-of-bounds limit rejected cleanly
    bad = await client.get(
        f"/api/riders/{rider['id']}/offers?limit=999",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert bad.status_code == 422
    assert bad.json()["error"]["code"] == "VALIDATION_ERROR"
    assert uuid.UUID(rider["id"])
