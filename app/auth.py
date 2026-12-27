import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import bcrypt
import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
from fastapi import Depends, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.database import get_db
from app.errors import AppError
from app.models import User

bearer_scheme = HTTPBearer(auto_error=False)
_argon2_hasher = PasswordHasher(time_cost=2, memory_cost=65536, parallelism=2)


def hash_password(password: str) -> str:
    """Hash passwords using Argon2id."""
    return _argon2_hasher.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    """Verify Argon2id hashes, with backward-compatible fallback for legacy bcrypt hashes."""
    if password_hash.startswith("$argon2"):
        try:
            return _argon2_hasher.verify(password_hash, password)
        except (VerifyMismatchError, VerificationError, InvalidHashError):
            return False
    if password_hash.startswith(("$2a$", "$2b$", "$2y$")):
        try:
            return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))
        except ValueError:
            return False
    return False


async def hash_password_async(password: str) -> str:
    """Run CPU-heavy Argon2id hashing off the asyncio event loop."""
    return await asyncio.to_thread(hash_password, password)


async def verify_password_async(password: str, password_hash: str) -> bool:
    """Run CPU-heavy Argon2id/bcrypt verification off the asyncio event loop."""
    return await asyncio.to_thread(verify_password, password, password_hash)


def create_access_token(user_id: str, role: str, email: str) -> str:
    settings = get_settings()
    now = datetime.now(UTC)
    payload = {
        "sub": user_id,
        "role": role,
        "email": email,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=settings.jwt_expire_minutes)).timestamp()),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> dict:
    settings = get_settings()
    try:
        return jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token") from exc


async def _resolve_user_from_token(token: str, db: AsyncSession) -> User:
    payload = decode_access_token(token)
    user_id = payload.get("sub")
    if not user_id:
        raise AppError(401, "INVALID_TOKEN", "Token payload missing subject")
    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if user is None:
        raise AppError(401, "USER_NOT_FOUND", "Authenticated user no longer exists")
    return user


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db),
) -> User:
    if credentials is None or not credentials.credentials:
        raise AppError(401, "MISSING_TOKEN", "Authorization Bearer token is required")
    return await _resolve_user_from_token(credentials.credentials, db)


async def get_current_user_sse(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
) -> User:
    raw_token = credentials.credentials if credentials and credentials.credentials else token
    if not raw_token:
        raise AppError(401, "MISSING_TOKEN", "Bearer token or ?token= query parameter is required")
    return await _resolve_user_from_token(raw_token, db)


def require_roles(*allowed_roles: str) -> Callable:
    async def dependency(user: User = Depends(get_current_user)) -> User:
        if user.role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN_ROLE",
                f"Role '{user.role}' is not permitted for this action",
                {"required_roles": list(allowed_roles), "actual_role": user.role},
            )
        return user

    return dependency
