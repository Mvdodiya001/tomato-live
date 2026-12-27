import logging
from typing import Any

from arq import cron

from app.config import get_settings
from app.database import close_db, get_session_factory, init_db
from app.redis_client import close_redis, get_arq_pool, get_redis, parse_redis_settings
from app.services.dispatch import (
    check_offer_timeout_job,
    dispatch_order_job,
    redispatch_stuck_orders_job,
)
from app.services.geo import sweep_offline_riders

logger = logging.getLogger("tomato.worker")


async def startup(ctx: dict[str, Any]) -> None:
    await init_db()
    ctx["redis"] = await get_redis()
    ctx["arq_pool"] = await get_arq_pool()
    logger.info("Tomato Live dispatch worker started")


async def shutdown(ctx: dict[str, Any]) -> None:
    await close_redis()
    await close_db()
    logger.info("Tomato Live dispatch worker stopped")


async def dispatch_order(ctx: dict[str, Any], order_id: str, retry_count: int = 0) -> dict[str, Any]:
    session_factory = get_session_factory()
    async with session_factory() as db:
        return await dispatch_order_job(
            db=db,
            redis=ctx["redis"],
            arq_pool=ctx.get("arq_pool"),
            order_id=order_id,
            retry_count=retry_count,
        )


async def check_offer_timeout(ctx: dict[str, Any], offer_id: str) -> dict[str, Any]:
    session_factory = get_session_factory()
    async with session_factory() as db:
        return await check_offer_timeout_job(
            db=db,
            redis=ctx["redis"],
            arq_pool=ctx.get("arq_pool"),
            offer_id=offer_id,
        )


async def sweep_offline_riders_cron(ctx: dict[str, Any]) -> dict[str, Any]:
    session_factory = get_session_factory()
    async with session_factory() as db:
        removed = await sweep_offline_riders(ctx["redis"], db)
        return {"swept_count": len(removed)}


async def redispatch_stuck_orders_cron(ctx: dict[str, Any]) -> dict[str, Any]:
    session_factory = get_session_factory()
    async with session_factory() as db:
        count = await redispatch_stuck_orders_job(
            db=db,
            redis=ctx["redis"],
            arq_pool=ctx.get("arq_pool"),
        )
        return {"requeued_count": count}


class WorkerSettings:
    functions = [dispatch_order, check_offer_timeout]
    cron_jobs = [
        cron(sweep_offline_riders_cron, second={0, 15, 30, 45}),
        cron(redispatch_stuck_orders_cron, second={5, 15, 25, 35, 45, 55}),
    ]
    on_startup = startup
    on_shutdown = shutdown
    redis_settings = parse_redis_settings(get_settings().redis_url)
    max_jobs = 100
    job_timeout = 30
