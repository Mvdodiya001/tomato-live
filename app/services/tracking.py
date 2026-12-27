import asyncio
import json
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis


def order_track_channel(order_id: str) -> str:
    return f"order:track:{order_id}"


async def publish_order_event(
    redis: Redis,
    order_id: str,
    event_type: str,
    data: dict[str, Any],
) -> None:
    payload = {
        "event": event_type,
        "order_id": order_id,
        "timestamp": datetime.now(UTC).isoformat(),
        **data,
    }
    await redis.publish(order_track_channel(order_id), json.dumps(payload))


async def subscribe_order_events(
    redis: Redis,
    order_id: str,
    keepalive_seconds: float = 15.0,
) -> AsyncGenerator[dict[str, Any] | None, None]:
    """
    Async generator yielding decoded event dicts from Redis Pub/Sub,
    or None on keepalive interval so SSE/WS callers can flush heartbeats.
    """
    pubsub = redis.pubsub()
    channel = order_track_channel(order_id)
    await pubsub.subscribe(channel)
    try:
        while True:
            try:
                message = await asyncio.wait_for(
                    pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2),
                    timeout=keepalive_seconds,
                )
            except TimeoutError:
                yield None
                continue

            if message is None:
                await asyncio.sleep(0.05)
                continue

            if message.get("type") == "message":
                raw = message.get("data")
                if isinstance(raw, str):
                    try:
                        yield json.loads(raw)
                    except json.JSONDecodeError:
                        continue
    finally:
        try:
            await asyncio.shield(pubsub.unsubscribe(channel))
        except BaseException:
            pass
        try:
            await asyncio.shield(pubsub.aclose())
        except BaseException:
            pass
