from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.database import close_db, init_db
from app.errors import register_exception_handlers
from app.middleware import RedisRateLimitMiddleware
from app.redis_client import close_redis, get_arq_pool, get_redis
from app.routers import auth, dispatch, orders, payments, riders, support
from app.routers import eval as eval_router


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await init_db()
    await get_redis()
    await get_arq_pool()
    yield
    await close_redis()
    await close_db()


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
    app.add_middleware(RedisRateLimitMiddleware)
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
