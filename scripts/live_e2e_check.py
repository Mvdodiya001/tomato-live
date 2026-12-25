#!/usr/bin/env python3
"""
Real-world live production verification suite for Tomato Live.
Runs end-to-end checks across M1-M7, G1-style live concurrency, and Bonus features
against a deployed HTTPS URL.

Usage:
    python scripts/live_e2e_check.py --base-url https://tomato.161.118.188.165.sslip.io
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import time
import uuid

import httpx


def sign_webhook(body_dict: dict, secret: str, ts: int | None = None) -> tuple[bytes, str]:
    t = ts if ts is not None else int(time.time())
    raw = json.dumps(body_dict, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, f"t={t},v1={sig}"


async def run_checks(base_url: str, webhook_secret: str) -> None:
    print(f"\n=== Tomato Live Real-World Production Checks: {base_url} ===\n")
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        # 1. Health, Readiness, Metrics & OpenAPI docs
        h = await client.get("/api/health")
        assert h.status_code == 200 and h.json()["status"] == "ok", f"Health failed: {h.text}"
        ready_probe = await client.get("/api/health/ready")
        assert ready_probe.status_code == 200 and ready_probe.json()["status"] == "ready", f"Ready failed: {ready_probe.text}"
        metrics = await client.get("/api/metrics")
        assert metrics.status_code == 200 and "latency_ms" in metrics.json(), f"Metrics failed: {metrics.text}"
        docs = await client.get("/docs")
        assert docs.status_code == 200, f"Docs failed: {docs.status_code}"
        print("[PASS] 1. Health, readiness, metrics & OpenAPI /docs")

        # 2. Eval actors hook + Rate-limit headers (Bonus)
        actors_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": 3,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        assert actors_resp.status_code in (200, 201), f"Eval actors failed: {actors_resp.text}"
        actors = actors_resp.json()
        cust = actors["customers"][0]
        rest = actors["restaurants"][0]
        riders = actors["riders"]
        print("[PASS] 2. Eval hook POST /api/eval/actors")

        # 3. M1 RBAC & consistent error format
        forb = await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {rest['token']}", "Idempotency-Key": f"chk-{uuid.uuid4()}"},
            json={"restaurant_id": rest["id"], "total": 100.0},
        )
        assert forb.status_code == 403 and forb.json()["error"]["code"] == "FORBIDDEN_ROLE"
        assert "x-ratelimit-limit" in forb.headers, "Missing rate-limit header!"
        print("[PASS] 3. M1 RBAC, consistent error format & Bonus rate-limit headers")

        # 4. M2 Idempotent order creation
        idem_key = f"live-idem-{uuid.uuid4()}"
        order_payload = {
            "restaurant_id": rest["id"],
            "items": [{"name": "Paneer Tikka", "quantity": 1, "price": 320.0}],
            "dropoff_lat": 12.9810,
            "dropoff_lng": 77.6050,
        }
        o1 = await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
            json=order_payload,
        )
        o2 = await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
            json=order_payload,
        )
        assert o1.status_code == 201 and o2.status_code == 201
        assert o1.json()["id"] == o2.json()["id"]
        assert o1.json()["total"] == 320.0 and o1.json()["status"] == "PLACED"
        order_id = o1.json()["id"]
        print(f"[PASS] 4. M2 Idempotent order creation (order_id={order_id})")

        # 5. M2 + M6 Payment gate, forged/replay rejection, valid webhook & idempotency
        pre = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rest['token']}"},
            json={"status": "ACCEPTED"},
        )
        assert pre.status_code == 409 and pre.json()["error"]["code"] == "PAYMENT_REQUIRED"

        wh_body = {"id": f"live_evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order_id, "amount": 320.0}}
        raw_bad, bad_sig = sign_webhook(wh_body, "forged_secret")
        assert (await client.post("/api/payments/webhook", content=raw_bad, headers={"Content-Type": "application/json", "X-Signature": bad_sig})).status_code == 401

        raw_old, old_sig = sign_webhook(wh_body, webhook_secret, ts=int(time.time()) - 900)
        assert (await client.post("/api/payments/webhook", content=raw_old, headers={"Content-Type": "application/json", "X-Signature": old_sig})).status_code == 401

        raw_ok, ok_sig = sign_webhook(wh_body, webhook_secret)
        pay1 = await client.post("/api/payments/webhook", content=raw_ok, headers={"Content-Type": "application/json", "X-Signature": ok_sig})
        pay2 = await client.post("/api/payments/webhook", content=raw_ok, headers={"Content-Type": "application/json", "X-Signature": ok_sig})
        assert pay1.status_code == 200 and pay1.json()["order_status"] == "ACCEPTED" and pay1.json()["idempotent"] is False
        assert pay2.status_code == 200 and pay2.json()["idempotent"] is True
        print("[PASS] 5. M6 Signed payment webhook (forged/replay rejected, valid accepted, duplicate idempotent)")

        # 6. M4 Async dispatch via live arq worker
        ready = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rest['token']}"},
            json={"status": "READY"},
        )
        assert ready.status_code == 200 and ready.json()["status"] == "READY"

        assigned_rider = None
        assigned_offer = None
        for _ in range(20):
            for r in riders:
                off_resp = await client.get(
                    f"/api/riders/{r['id']}/offers",
                    headers={"Authorization": f"Bearer {r['token']}"},
                )
                for off in off_resp.json().get("offers", []):
                    if off["order_id"] == order_id:
                        assigned_rider = r
                        assigned_offer = off["offer_id"]
                        break
                if assigned_offer:
                    break
            if assigned_offer:
                break
            await asyncio.sleep(0.3)

        assert assigned_offer is not None and assigned_rider is not None, "Async worker did not dispatch offer in time!"

        # Concurrent accept race on the SAME offer (5 parallel calls -> exactly 1 succeeds)
        race_resps = await asyncio.gather(
            *[
                client.post(
                    f"/api/riders/{assigned_rider['id']}/offers/{assigned_offer}/accept",
                    headers={"Authorization": f"Bearer {assigned_rider['token']}"},
                )
                for _ in range(5)
            ]
        )
        ok_accepts = [r for r in race_resps if r.status_code == 200]
        assert len(ok_accepts) == 1, f"Expected exactly 1 accept, got {len(ok_accepts)}"
        print(f"[PASS] 6. M4 Async arq dispatch & live accept race (1/5 succeeded, rider={assigned_rider['id'][:8]})")

        # 7. M3 + M5 Live SSE tracking + real-time rider location ping + ETA update
        received_events: list[dict] = []

        async def consume_sse():
            async with client.stream(
                "GET",
                f"/api/orders/{order_id}/track?max_events=2",
                headers={"Authorization": f"Bearer {cust['token']}"},
            ) as stream:
                assert stream.status_code == 200
                async for line in stream.aiter_lines():
                    if line.startswith("data: "):
                        received_events.append(json.loads(line[6:]))

        sse_task = asyncio.create_task(consume_sse())
        await asyncio.sleep(0.5)

        # Rider pings new location -> should push live rider_location + ETA event to SSE
        ping = await client.post(
            f"/api/riders/{assigned_rider['id']}/location",
            headers={"Authorization": f"Bearer {assigned_rider['token']}"},
            json={"lat": 12.9750, "lng": 77.5980, "speed_kmh": 24.0},
        )
        assert ping.status_code == 200 and ping.json()["broadcast_orders"] >= 1
        await asyncio.wait_for(sse_task, timeout=10.0)
        assert len(received_events) == 2
        assert received_events[0]["event"] == "snapshot"
        assert received_events[1]["event"] == "rider_location"
        assert received_events[1]["eta_minutes"] is not None and received_events[1]["eta_minutes"] > 0
        assert received_events[1]["eta_seconds"] is not None and received_events[1]["eta_seconds"] > 0
        assert received_events[1]["lat"] is not None and received_events[1]["lng"] is not None
        print(f"[PASS] 7. M3 + M5 Live SSE tracking & ETA update (ETA={received_events[1]['eta_minutes']} min / {received_events[1]['eta_seconds']}s)")

        # 8. M7 AI Support grounded answer + delay classification
        sup = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"order_id": order_id, "question": "Where is my order and why is it taking time?"},
        )
        assert sup.status_code == 200
        sup_data = sup.json()
        assert sup_data["grounded_status"] == "READY"
        assert sup_data["payment_status"] == "PAID"
        assert "get_order_details" in sup_data["tools_used"]
        assert sup_data["delay_classification"]["reason"] in ("NO_DELAY", "RIDER_PICKUP_DELAY")
        print(f"[PASS] 8. M7 AI Support grounded answer (model={sup_data['model_used']}, reason={sup_data['delay_classification']['reason']})")

        # 9. Complete lifecycle PICKED_UP -> DELIVERED + verify post-pickup cancel rejected
        p = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {assigned_rider['token']}"},
            json={"status": "PICKED_UP"},
        )
        assert p.status_code == 200
        bad_cancel = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"status": "CANCELLED"},
        )
        assert bad_cancel.status_code == 409
        d = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {assigned_rider['token']}"},
            json={"status": "DELIVERED"},
        )
        assert d.status_code == 200 and d.json()["status"] == "DELIVERED"
        print("[PASS] 9. Full lifecycle READY -> PICKED_UP -> DELIVERED & post-pickup cancel blocked")

        # 10. Bonus surge endpoint
        surge = await client.get("/api/dispatch/surge?lat=12.9716&lng=77.5946")
        assert surge.status_code == 200 and "surge_multiplier" in surge.json()
        print(f"[PASS] 10. Bonus surge endpoint (multiplier={surge.json()['surge_multiplier']}x)")

    print("\nALL 10 REAL-WORLD PRODUCTION CHECKS PASSED!\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Live production E2E check for Tomato Live")
    parser.add_argument("--base-url", default="https://tomato.161.118.188.165.sslip.io")
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()
    asyncio.run(run_checks(args.base_url, args.webhook_secret))
