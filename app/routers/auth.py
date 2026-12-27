from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import create_access_token, get_current_user, hash_password_async, verify_password_async
from app.database import get_db
from app.errors import AppError
from app.models import Restaurant, Rider, User
from app.schemas import AuthResponse, LoginRequest, RegisterRequest

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(body: RegisterRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    if body.role == "admin":
        raise AppError(
            403,
            "ADMIN_REGISTRATION_FORBIDDEN",
            "Admin accounts cannot be self-registered via the public API",
        )

    email = body.email.strip().lower()
    existing = await db.execute(select(User).where(User.email == email))
    if existing.scalar_one_or_none() is not None:
        raise AppError(409, "EMAIL_ALREADY_EXISTS", "A user with this email already exists")

    user = User(
        email=email,
        password_hash=await hash_password_async(body.password),
        role=body.role,
        name=body.name.strip(),
    )
    db.add(user)
    try:
        await db.flush()

        if body.role == "restaurant":
            db.add(
                Restaurant(
                    id=user.id,
                    name=body.name.strip(),
                    lat=body.lat if body.lat is not None else 12.9716,
                    lng=body.lng if body.lng is not None else 77.5946,
                )
            )
        elif body.role == "rider":
            db.add(
                Rider(
                    id=user.id,
                    capacity=body.capacity,
                    active_orders_count=0,
                    is_online=False,
                )
            )

        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise AppError(409, "EMAIL_ALREADY_EXISTS", "A user with this email already exists") from exc

    token = create_access_token(user.id, user.role, user.email)
    return AuthResponse(id=user.id, email=user.email, role=user.role, name=user.name, token=token)


@router.post("/login", response_model=AuthResponse)
async def login(body: LoginRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    email = body.email.strip().lower()
    result = await db.execute(select(User).where(User.email == email))
    user = result.scalar_one_or_none()
    if user is None or not await verify_password_async(body.password, user.password_hash):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    token = create_access_token(user.id, user.role, user.email)
    return AuthResponse(id=user.id, email=user.email, role=user.role, name=user.name, token=token)


@router.get("/me")
async def get_me(user: User = Depends(get_current_user)) -> dict:
    return {
        "id": user.id,
        "email": user.email,
        "role": user.role,
        "name": user.name,
    }
