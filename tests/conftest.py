import hashlib
import hmac
import json
import os
import time
from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

# Ensure test env vars are set before importing app modules
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://tomato:tomato@localhost:5439/tomato_live")
os.environ.setdefault("REDIS_URL", "redis://localhost:6389/0")
os.environ.setdefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
os.environ.setdefault("ENABLE_EVAL_HOOKS", "true")
os.environ.setdefault("RATE_LIMIT_ENABLED", "false")

from app.database import close_db, init_db
from app.main import create_app
from app.redis_client import close_redis, get_redis


def sign_webhook(body_dict: dict, secret: str = "whsec_aiopen_r2_test", timestamp: int | None = None) -> tuple[bytes, str]:
    ts = timestamp if timestamp is not None else int(time.time())
    raw = json.dumps(body_dict, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw, hashlib.sha256).hexdigest()
    return raw, f"t={ts},v1={sig}"


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    await init_db()
    redis = await get_redis()
    await redis.flushdb()

    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac

    await close_redis()
    await close_db()
