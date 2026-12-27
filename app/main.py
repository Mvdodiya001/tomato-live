import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.auth import hash_password_async
from app.config import get_settings
from app.database import close_db, get_session_factory, init_db
from app.errors import register_exception_handlers
from app.logging_config import configure_logging
from app.metrics import ObservabilityMiddleware
from app.middleware import NullByteGuardMiddleware, RedisRateLimitMiddleware, SafeGZipMiddleware
from app.models import Restaurant, Rider, User
from app.redis_client import close_redis, get_arq_pool, get_redis
from app.routers import auth, dispatch, orders, payments, riders, support
from app.routers import eval as eval_router
from app.telemetry import setup_telemetry

logger = logging.getLogger("tomato.main")


async def seed_default_accounts() -> None:
    """Idempotently seed admin + fixed demo logins for manual verification and docs."""
    settings = get_settings()
    accounts = [
        (settings.admin_email.strip().lower(), settings.admin_password, "admin", "Tomato Admin"),
        ("customer@tomato.demo", settings.demo_password, "customer", "Demo Customer"),
        ("restaurant@tomato.demo", settings.demo_password, "restaurant", "Demo Kitchen"),
        ("rider@tomato.demo", settings.demo_password, "rider", "Demo Rider"),
    ]
    session_factory = get_session_factory()
    for email, raw_pw, role, name in accounts:
        if not email or not raw_pw:
            continue
        async with session_factory() as db:
            exists = (await db.execute(select(User.id).where(User.email == email))).scalar_one_or_none()
            if exists is not None:
                continue
            user = User(email=email, password_hash=await hash_password_async(raw_pw), role=role, name=name)
            db.add(user)
            try:
                await db.flush()
                if role == "restaurant":
                    db.add(Restaurant(id=user.id, name=name, lat=12.9716, lng=77.5946))
                elif role == "rider":
                    db.add(Rider(id=user.id, capacity=2, active_orders_count=0, is_online=False))
                await db.commit()
            except IntegrityError:
                await db.rollback()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)
    setup_telemetry()
    if settings.app_env.lower() == "production" and settings.jwt_secret.startswith("dev-secret"):
        logger.warning("Insecure default JWT_SECRET detected in production environment")
    await init_db()
    await seed_default_accounts()
    await get_redis()
    await get_arq_pool()
    logger.info("tomato_live_started", extra={"extra_fields": {"env": settings.app_env}})
    yield
    await close_redis()
    await close_db()
    logger.info("tomato_live_stopped")


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        description=(
            "Tomato Live: Real-time Order Dispatch, Live Rider Tracking (SSE + WebSocket), "
            "HMAC Payment Webhooks, and Grounded AI Support Backend."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(SafeGZipMiddleware, minimum_size=500)
    app.add_middleware(RedisRateLimitMiddleware)
    app.add_middleware(NullByteGuardMiddleware)
    app.add_middleware(ObservabilityMiddleware)
    register_exception_handlers(app)

    app.include_router(dispatch.router)
    app.include_router(auth.router)
    app.include_router(eval_router.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)

    @app.get("/", tags=["Health & Dispatch Ops"])
    async def root() -> dict:
        return {
            "service": settings.app_name,
            "docs": "/docs",
            "health": "/api/health",
        }

    return app


app = create_app()
