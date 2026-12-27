import hashlib
import hmac
import json
import logging
import time
from datetime import UTC, datetime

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
logger = logging.getLogger("tomato.payments")


def _parse_signature_header(sig_header: str) -> tuple[int, list[str]]:
    timestamp_str: str | None = None
    v1_sigs: list[str] = []
    for item in sig_header.split(","):
        if "=" not in item:
            continue
        k, v = item.strip().split("=", 1)
        key = k.strip().lower()
        val = v.strip()
        if key == "t":
            timestamp_str = val
        elif key == "v1" and val:
            v1_sigs.append(val.lower())

    if timestamp_str is None or not v1_sigs:
        raise AppError(
            401,
            "INVALID_WEBHOOK_SIGNATURE",
            "X-Signature header must be formatted as 't=<unix_seconds>,v1=<hex_hmac>'",
        )
    if len(timestamp_str) > 20:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Invalid timestamp in X-Signature")
    try:
        timestamp = int(timestamp_str)
    except ValueError as exc:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Invalid timestamp in X-Signature") from exc

    return timestamp, v1_sigs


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
    ts, provided_sigs = _parse_signature_header(x_signature)

    # Replay protection: reject stale or far-future timestamps
    now_ts = int(time.time())
    if abs(now_ts - ts) > settings.payment_webhook_tolerance_seconds:
        raise AppError(
            401,
            "WEBHOOK_REPLAY_REJECTED",
            "Webhook timestamp is outside the allowed tolerance window",
            {"timestamp": ts, "server_time": now_ts},
        )

    signed_payload = f"{ts}.".encode() + raw_body
    expected_sig = hmac.new(
        settings.payment_webhook_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest().lower()

    if not any(hmac.compare_digest(expected_sig, s) for s in provided_sigs):
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Webhook signature verification failed")

    try:
        if b"\x00" in raw_body:
            raise ValueError("Null bytes are not permitted in webhook payload")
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

    now = datetime.now(UTC)
    previous_status = order.status
    status_changed = False

    if payload.type == "payment.succeeded":
        # Validate payment amount matches order total (allowing paise/cents x100 representation)
        if payload.data.amount is not None and order.total > 0:
            amt = float(payload.data.amount)
            matches_exact = abs(amt - order.total) <= 0.01
            matches_minor_units = abs(amt - round(order.total * 100, 2)) <= 1.0
            if not (matches_exact or matches_minor_units):
                expected_total = order.total
                await db.rollback()
                raise AppError(
                    409,
                    "AMOUNT_MISMATCH",
                    f"Payment amount {payload.data.amount} does not match order total {expected_total}",
                    {"expected_total": expected_total, "received_amount": payload.data.amount},
                )

        order.payment_status = "PAID"
        order.paid_at = now
        order.updated_at = now
        if order.status == "CANCELLED":
            # Never resurrect a cancelled order; log audit event for ops refund review
            db.add(
                OrderEvent(
                    order_id=order.id,
                    event_type="PAYMENT_SUCCEEDED_AFTER_CANCEL",
                    payload={"webhook_id": payload.id, "amount": payload.data.amount},
                )
            )
        else:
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
        try:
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
        except Exception:
            logger.exception("Failed to publish payment status_update for order %s", order.id)

    return {
        "received": True,
        "idempotent": False,
        "event_id": payload.id,
        "order_id": order.id,
        "order_status": order.status,
        "payment_status": order.payment_status,
    }
