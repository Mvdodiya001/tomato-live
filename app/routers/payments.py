import hashlib
import hmac
import json
import time
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Header, Request
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.database import get_db
from app.errors import AppError
from app.models import Order, OrderEvent, ProcessedWebhook
from app.redis_client import get_redis
from app.schemas import PaymentWebhookPayload
from app.services.tracking import publish_order_event

router = APIRouter(prefix="/api/payments", tags=["Payments"])


def _parse_signature_header(sig_header: str) -> tuple[int, str]:
    parts: dict[str, str] = {}
    for item in sig_header.split(","):
        if "=" not in item:
            continue
        k, v = item.strip().split("=", 1)
        parts[k.strip()] = v.strip()

    if "t" not in parts or "v1" not in parts:
        raise AppError(
            401,
            "INVALID_WEBHOOK_SIGNATURE",
            "X-Signature header must be formatted as 't=<unix_seconds>,v1=<hex_hmac>'",
        )
    try:
        timestamp = int(parts["t"])
    except ValueError as exc:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Invalid timestamp in X-Signature") from exc

    return timestamp, parts["v1"]


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
) -> dict:
    settings = get_settings()
    if not x_signature:
        raise AppError(401, "MISSING_WEBHOOK_SIGNATURE", "X-Signature header is required")

    raw_body = await request.body()
    ts, provided_sig = _parse_signature_header(x_signature)

    # Replay protection: reject stale or far-future timestamps
    now_ts = int(time.time())
    if abs(now_ts - ts) > settings.payment_webhook_tolerance_seconds:
        raise AppError(
            401,
            "WEBHOOK_REPLAY_REJECTED",
            "Webhook timestamp is outside the allowed tolerance window",
            {"timestamp": ts, "server_time": now_ts},
        )

    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        settings.payment_webhook_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected_sig, provided_sig):
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Webhook signature verification failed")

    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookPayload.model_validate(parsed_json)
    except Exception as exc:
        raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", f"Malformed webhook payload: {exc}") from exc

    # Atomic idempotency check via ON CONFLICT DO NOTHING
    stmt = (
        pg_insert(ProcessedWebhook)
        .values(
            event_id=payload.id,
            event_type=payload.type,
            order_id=payload.data.order_id,
            payload=parsed_json,
        )
        .on_conflict_do_nothing(index_elements=["event_id"])
        .returning(ProcessedWebhook.event_id)
    )
    inserted = (await db.execute(stmt)).scalar_one_or_none()
    if inserted is None:
        await db.rollback()
        return {
            "received": True,
            "idempotent": True,
            "event_id": payload.id,
            "order_id": payload.data.order_id,
            "message": "Webhook event already processed",
        }

    order_res = await db.execute(
        select(Order).where(Order.id == payload.data.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        await db.rollback()
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{payload.data.order_id}' not found")

    now = datetime.now(timezone.utc)
    previous_status = order.status
    status_changed = False

    if payload.type == "payment.succeeded":
        order.payment_status = "PAID"
        order.paid_at = now
        order.updated_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type="PAYMENT_SUCCEEDED",
                payload={"webhook_id": payload.id, "amount": payload.data.amount},
            )
        )
        if order.status == "PLACED":
            order.status = "ACCEPTED"
            order.accepted_at = now
            status_changed = True
            db.add(
                OrderEvent(
                    order_id=order.id,
                    event_type="STATUS_CHANGED",
                    payload={
                        "from": previous_status,
                        "to": "ACCEPTED",
                        "trigger": "payment.succeeded",
                    },
                )
            )
    elif payload.type == "payment.failed":
        order.payment_status = "FAILED"
        order.updated_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type="PAYMENT_FAILED",
                payload={"webhook_id": payload.id},
            )
        )

    await db.commit()

    if status_changed:
        redis = await get_redis()
        await publish_order_event(
            redis,
            order.id,
            "status_update",
            {
                "status": order.status,
                "previous_status": previous_status,
                "payment_status": order.payment_status,
                "rider_id": order.rider_id,
                "eta_minutes": None,
            },
        )

    return {
        "received": True,
        "idempotent": False,
        "event_id": payload.id,
        "order_id": order.id,
        "order_status": order.status,
        "payment_status": order.payment_status,
    }
