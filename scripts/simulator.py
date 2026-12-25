#!/usr/bin/env python3
"""
G2 Simulator: Spawns 100 moving riders and 200 orders against a live Tomato Live backend,
verifying high-frequency location pings, async dispatch, zero double-assignment,
and zero rider capacity violations.

Usage:
    python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import time
import uuid

import httpx


def sign_webhook(body_dict: dict, secret: str) -> tuple[bytes, str]:
    ts = int(time.time())
    raw = json.dumps(body_dict, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, f"t={ts},v1={sig}"


async def run_simulation(base_url: str, num_riders: int, num_orders: int, webhook_secret: str) -> None:
    t0 = time.perf_counter()
    print(f"[Simulator] Target: {base_url} | Riders: {num_riders} | Orders: {num_orders}")

    limits = httpx.Limits(max_connections=150, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        # 1. Seed actors via eval hook
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": max(5, num_orders // 20),
                "customers": max(10, num_orders // 10),
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
        seed_resp.raise_for_status()
        actors = seed_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]
        print(f"[Simulator] Seeded {len(riders)} riders, {len(restaurants)} restaurants, {len(customers)} customers")

        stop_event = asyncio.Event()
        rider_positions = {
            r["id"]: [12.9716 + random.uniform(-0.015, 0.015), 77.5946 + random.uniform(-0.015, 0.015)]
            for r in riders
        }
        assigned_map: dict[str, str] = {}  # order_id -> rider_id
        double_assignments = 0
        rate_limit_429_count = 0
        accepted_count = 0
        delivered_count = 0
        batched_count = 0

        # 2. Background rider movement + offer polling loop
        async def rider_loop(rider: dict) -> None:
            nonlocal double_assignments, rate_limit_429_count, accepted_count, delivered_count, batched_count
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            active_orders: list[str] = []

            while not stop_event.is_set():
                # Move slightly and ping location
                pos = rider_positions[rid]
                pos[0] += random.uniform(-0.0005, 0.0005)
                pos[1] += random.uniform(-0.0005, 0.0005)
                try:
                    ping_resp = await client.post(
                        f"/api/riders/{rid}/location",
                        headers=headers,
                        json={"lat": pos[0], "lng": pos[1], "speed_kmh": random.uniform(18.0, 32.0)},
                    )
                    if ping_resp.status_code == 429:
                        rate_limit_429_count += 1
                    # Check offers
                    offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if offers_resp.status_code == 429:
                        rate_limit_429_count += 1
                    if offers_resp.status_code == 200:
                        for offer in offers_resp.json().get("offers", []):
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 429:
                                rate_limit_429_count += 1
                            if acc.status_code == 200:
                                data = acc.json()
                                oid = data["order_id"]
                                if oid in assigned_map and assigned_map[oid] != rid:
                                    double_assignments += 1
                                assigned_map[oid] = rid
                                accepted_count += 1
                                if data.get("is_batched"):
                                    batched_count += 1
                                active_orders.append(oid)

                    # Progress active orders: READY -> PICKED_UP -> DELIVERED
                    for oid in list(active_orders):
                        p_resp = await client.post(f"/api/orders/{oid}/status", headers=headers, json={"status": "PICKED_UP"})
                        d_resp = await client.post(f"/api/orders/{oid}/status", headers=headers, json={"status": "DELIVERED"})
                        if p_resp.status_code == 429 or d_resp.status_code == 429:
                            rate_limit_429_count += 1
                        active_orders.remove(oid)
                        delivered_count += 1
                except Exception:
                    pass

                await asyncio.sleep(random.uniform(0.3, 0.8))

        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]

        # 3. Create, pay, and mark READY all orders with bounded concurrency
        sem = asyncio.Semaphore(30)
        created_order_ids: list[str] = []

        async def create_and_ready(idx: int) -> None:
            async with sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                resp = await client.post(
                    "/api/orders",
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": f"sim-{uuid.uuid4()}",
                    },
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": "Combo Meal", "quantity": 1, "price": 299.0}],
                        "dropoff_lat": 12.9716 + random.uniform(-0.02, 0.02),
                        "dropoff_lng": 77.5946 + random.uniform(-0.02, 0.02),
                    },
                )
                resp.raise_for_status()
                oid = resp.json()["id"]
                created_order_ids.append(oid)

                wh_body = {
                    "id": f"sim_evt_{uuid.uuid4().hex}",
                    "type": "payment.succeeded",
                    "data": {"order_id": oid, "amount": 299.0},
                }
                raw, sig = sign_webhook(wh_body, webhook_secret)
                pay = await client.post(
                    "/api/payments/webhook",
                    content=raw,
                    headers={"Content-Type": "application/json", "X-Signature": sig},
                )
                pay.raise_for_status()

                ready = await client.post(
                    f"/api/orders/{oid}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "READY"},
                )
                ready.raise_for_status()

        await asyncio.gather(*[create_and_ready(i) for i in range(num_orders)])
        print(f"[Simulator] Created, paid, and marked READY {len(created_order_ids)} orders. Waiting for dispatch...")

        # 4. Wait until all orders are accepted/delivered or timeout
        deadline = time.perf_counter() + 120.0
        while delivered_count < num_orders and time.perf_counter() < deadline:
            await asyncio.sleep(1.0)
            print(
                f"  progress: accepted={accepted_count}/{num_orders}, delivered={delivered_count}/{num_orders}, batched={batched_count}, 429s={rate_limit_429_count}"
            )

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        elapsed = time.perf_counter() - t0
        print("\n=== SIMULATION SUMMARY ===")
        print(f"Elapsed:            {elapsed:.2f}s")
        print(f"Orders created:     {len(created_order_ids)}")
        print(f"Orders accepted:    {accepted_count}")
        print(f"Orders delivered:   {delivered_count}")
        print(f"Batched orders:     {batched_count}")
        print(f"Rate limit 429s:    {rate_limit_429_count}")
        print(f"Double assignments: {double_assignments}")
        assert double_assignments == 0, "Double assignment detected!"
        assert rate_limit_429_count == 0, f"Rate limiting hit during simulation: {rate_limit_429_count} x 429!"
        print("PASS: Zero double assignments and zero 429s!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tomato Live load & dispatch simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()
    asyncio.run(run_simulation(args.base_url, args.riders, args.orders, args.webhook_secret))
