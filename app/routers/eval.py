import random
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import create_access_token
from app.config import get_settings
from app.database import get_db
from app.errors import AppError
from app.models import Restaurant, Rider, User
from app.redis_client import get_redis
from app.schemas import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderActor,
    EvalSimpleActor,
)
from app.services.geo import RIDER_EXISTS_PREFIX, record_rider_location

router = APIRouter(prefix="/api/eval", tags=["Eval Test Hooks"])

# Precomputed placeholder hash for eval actors (avoids bcrypt CPU cost when spawning 100+ actors)
EVAL_PASSWORD_HASH = "$2b$12$evalactorplaceholderhashnotforlogin0000000000000000000000"


@router.post("/actors", response_model=EvalActorsResponse, status_code=status.HTTP_200_OK)
async def create_eval_actors(
    body: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(403, "EVAL_HOOKS_DISABLED", "Eval hooks are disabled on this server")

    redis = await get_redis()
    now = datetime.now(UTC)
    batch_tag = uuid.uuid4().hex[:8]

    riders_out: list[EvalRiderActor] = []
    restaurants_out: list[EvalSimpleActor] = []
    customers_out: list[EvalSimpleActor] = []

    rider_coords: list[tuple[str, float, float]] = []
    rider_models: list[Rider] = []
    restaurant_models: list[Restaurant] = []

    # Create riders near requested coordinates
    for i in range(body.riders):
        uid = str(uuid.uuid4())
        email = f"rider-{batch_tag}-{i}@eval.tomato.local"
        lat = body.near.lat + random.uniform(-0.008, 0.008)
        lng = body.near.lng + random.uniform(-0.008, 0.008)
        db.add(User(id=uid, email=email, password_hash=EVAL_PASSWORD_HASH, role="rider", name=f"Rider {i+1}"))
        rider_models.append(
            Rider(
                id=uid,
                capacity=body.rider_capacity,
                active_orders_count=0,
                is_online=True,
                last_lat=lat,
                last_lng=lng,
                last_seen_at=now,
            )
        )
        rider_coords.append((uid, lat, lng))
        token = create_access_token(uid, "rider", email)
        riders_out.append(EvalRiderActor(id=uid, token=token, capacity=body.rider_capacity))

    # Create restaurants near requested coordinates
    for i in range(body.restaurants):
        uid = str(uuid.uuid4())
        email = f"restaurant-{batch_tag}-{i}@eval.tomato.local"
        lat = body.near.lat + random.uniform(-0.005, 0.005)
        lng = body.near.lng + random.uniform(-0.005, 0.005)
        db.add(User(id=uid, email=email, password_hash=EVAL_PASSWORD_HASH, role="restaurant", name=f"Restaurant {i+1}"))
        restaurant_models.append(Restaurant(id=uid, name=f"Tomato Kitchen {i+1}", lat=lat, lng=lng))
        token = create_access_token(uid, "restaurant", email)
        restaurants_out.append(EvalSimpleActor(id=uid, token=token))

    # Create customers
    for i in range(body.customers):
        uid = str(uuid.uuid4())
        email = f"customer-{batch_tag}-{i}@eval.tomato.local"
        db.add(User(id=uid, email=email, password_hash=EVAL_PASSWORD_HASH, role="customer", name=f"Customer {i+1}"))
        token = create_access_token(uid, "customer", email)
        customers_out.append(EvalSimpleActor(id=uid, token=token))

    # Flush users first so FK references in riders & restaurants succeed
    await db.flush()
    db.add_all(rider_models)
    db.add_all(restaurant_models)
    await db.commit()

    # Seed rider locations in Redis GEO so they are immediately online & dispatchable
    for uid, lat, lng in rider_coords:
        await record_rider_location(redis, uid, lat, lng, speed_kmh=22.0)
        await redis.set(f"{RIDER_EXISTS_PREFIX}{uid}", "1", ex=3600)

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
