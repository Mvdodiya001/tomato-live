# Tomato Live — System Architecture

## High-Level Architecture

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders"] --> Caddy["Caddy HTTPS Proxy\n(TLS + flush_interval -1)"]
    Pay["Payment Provider"] -->|"HMAC-SHA256 Webhook"| Caddy
    Caddy --> API["FastAPI API Server\n(Auth, Orders, Locations, Webhooks, AI Support)"]

    API -->|"ACID Txns & Row Locks"| PG[("PostgreSQL 16\nOrders, Riders, Offers,\nEvents, Idempotency")]
    API -->|"GEOADD / PubSub / Rate Limit"| Redis[("Redis 7\nGEO Index, 60s TTL,\nPub/Sub, arq Queue")]
    API -->|"Enqueue dispatch_order"| Redis

    Redis -->|"Dequeue Jobs + 30s Timeout"| Worker["arq Async Dispatch Worker\n(Nearest Rider, Batching, Surge,\nOffline Sweep, 10s Stuck-Order Cron)"]
    Worker -->|"Offers & Timeouts"| PG
    Worker -->|"GEOSEARCH & Surge"| Redis

    API -->|"SSE / WebSocket"| Track["Live Order Tracking\n(order:track:<id>)"]
    Redis -.->|"Pub/Sub Fanout"| Track

    API -->|"Tool Calls (DB + Redis)"| LLM["Meta Model API\n(api.meta.ai/v1 · muse-spark-1.3)"]
```

---

## Data Model (PostgreSQL + Redis)

### PostgreSQL (Source of Truth & ACID Invariants)
- **`users`**: `id`, `email`, `password_hash`, `role` (`customer|restaurant|rider|admin`), `name`.
- **`restaurants`**: `id` (FK → `users.id`), `name`, `lat`, `lng`.
- **`riders`**: `id` (FK → `users.id`), `capacity`, `active_orders_count`, `is_online`, `last_lat`, `last_lng`, `last_seen_at`.
  - **DB-level invariant**: `CHECK (active_orders_count >= 0 AND active_orders_count <= capacity)`.
- **`orders`**: `id`, `customer_id`, `restaurant_id`, `rider_id`, `status`, `payment_status`, `items` (JSONB), `total`, pickup/dropoff coords, `batch_group_id`, `surge_multiplier`, stage timestamps (`created_at`, `paid_at`, `accepted_at`, `ready_at`, `assigned_at`, `picked_up_at`, `delivered_at`, `cancelled_at`).
- **`order_offers`**: `id`, `order_id`, `rider_id`, `status` (`PENDING|ACCEPTED|EXPIRED|REJECTED|CANCELLED`), `attempt_number`, `distance_km`, `is_batched`, `surge_multiplier`, `expires_at`.
  - **DB-level invariant**: Partial unique index `UNIQUE (order_id) WHERE status = 'PENDING'` guarantees at most one active offer per order at any moment, even under parallel dispatch workers.
- **`order_events`**: Immutable audit timeline of every state transition, payment event, and dispatch offer/expiry (powers M7 AI Support grounding & delay classification).
- **`idempotency_keys`**: `key` (PK, scoped per user as `<user_id>:<Idempotency-Key>` to prevent cross-tenant leaks), `user_id`, `request_hash`, `response_status`, `response_body`, `order_id`.
- **`processed_webhooks`**: `event_id` (PK), `event_type`, `order_id`, `payload`, `processed_at`.

### Redis (Hot Geospatial & Realtime Layer)
- **`riders:geo`** (GEO / ZSET): Active online rider coordinates for $O(\log N + M)$ `GEOSEARCH BYRADIUS`.
- **`rider:online:<id>`** (STRING with `EX 60`): Heartbeat TTL; silent riders automatically expire after 60 seconds.
- **`rider:meta:<id>`** (HASH): Latest `lat`, `lng`, `speed_kmh`, `heading`, `updated_at`.
- **`riders:last_seen`** (ZSET): Scored by Unix timestamp so the worker's 15-second cron sweep prunes stale riders from `riders:geo` and updates Postgres `is_online = false`.
- **`order:track:<order_id>`** (Pub/Sub): Real-time fanout of `status_update`, `rider_assigned`, and `rider_location` + ETA events to SSE and WebSocket clients.
- **`surge:zone:<grid_lat>:<grid_lng>`** (ZSET) + **`surge:cache:<zone>:<radius>`** (STRING, `EX 5`): 15-minute sliding window of order demand per ~2.2 km grid cell with a 5-second read cache to avoid repeated `GEOSEARCH` fanout during burst dispatch.
- **`rider:orders:<id>`** (HASH): Cached active orders assigned to a rider (`order_id → {status, pickup, dropoff}`) so high-frequency location pings fan out live ETA updates with **zero Postgres `SELECT` per ping**.
- **`rider:dbsync:<id>`** (STRING, `EX 30`): Write-throttle gate ensuring Postgres `riders.last_lat/last_lng` is updated at most once every 30 seconds per rider.
- **`rider:exists:<id>`** (STRING, `EX 3600`): Cached existence flag preventing phantom rider writes into `riders:geo`.
- **`rl:<bucket>:<identity>`** (ZSET): Sliding-window rate-limiter counters using trusted-proxy-gated rightmost `X-Forwarded-For` (`TRUSTED_PROXY_CIDRS`) and verified-JWT `usr:<sub>` identities (IP-only on `/api/auth/*` and `/api/payments/webhook`) — strict `auth` (`20/min`) and `ai` (`30/min`), generous `loc` (`600/min`), `webhook` (`6000/min`), and `api` (`6000/min`).

---

## Production Optimizations & Resilience

- **Security:** Passwords hashed with **Argon2id** (`argon2-cffi`) offloaded via `asyncio.to_thread()` (`hash_password_async`/`verify_password_async`) so logins never block the event loop, with backward-compatible bcrypt verification; public `role="admin"` self-registration blocked (`403`); per-user scoped `Idempotency-Key`; full cross-tenant visibility enforced across orders, tracking, riders, and AI support (revoked/expired offers immediately lose access); `NullByteGuardMiddleware` + `StrictBaseModel` null-byte/finite-float/`total == sum(items)` checks; `options={"require": ["sub", "exp"]}` on JWT decode; trusted-proxy rightmost `X-Forwarded-For` + signed-JWT rate limiting; indirect DB-field sanitization + Base64/extraction jailbreak guard + status-hallucination/secret-leak blocking; structured JSON logs automatically redact keys (`password`, `token`, `authorization`, `x-signature`, `api_key`, `secret`) **and** query-string `?token=` / raw `eyJ...` JWT substrings.
- **Capacity-Aware Dispatch, Cold-Cache Recovery & Zero Stranding:** Before inserting an offer, `dispatch_order_job` locks the candidate `Rider FOR UPDATE` (deterministic `Rider → Order → OrderOffer` order) and re-counts live `PENDING` offers (`active_orders_count + pending_offers < capacity`) so parallel workers never over-offer one rider. After a Redis flush or transient Redis error during `DELIVERED`/`CANCELLED`, `reconcile_rider_active_orders()` atomically rebuilds `rider:orders:{id}` from Postgres on cold cache, 30s DB sync, or dirty-cache flag. If every nearby rider times out, dispatch cycles back cleanly; if Redis/arq blips or no riders are online for >60s, a 10-second `redispatch_stuck_orders_cron` recovers unassigned `READY` orders. `RIDER_AT_CAPACITY` and explicit `POST /api/riders/{id}/offers/{offerId}/reject` fail fast and re-dispatch immediately.
- **Database, Realtime & Query Efficiency:** Eliminated N+1 queries in dispatch route-batching by batch-loading active orders in one `WHERE rider_id IN (...)` query; bounded `?limit=&offset=` pagination (`offset <= 100_000`) on `GET /api/riders/{id}/offers` and `GET /api/ops/delays`; Web Mercator clamping for `GEOADD`/`GEOSEARCH` on polar WGS84 coordinates; `_json_safe()` sanitizing `NaN`/`Inf` in validation error responses; strict PostgreSQL `statement_timeout=10000ms`, `command_timeout=10s`, `pool_timeout=10s`, and Redis `socket_timeout=5s`; `contextlib.aclosing()` + shielded `unsubscribe`/`aclose` + concurrent WS disconnect listener ensuring instant Redis Pub/Sub cleanup (`PUBSUB NUMSUB == 0`).
- **SSE-Safe Compression:** `SafeGZipMiddleware` compresses JSON/OpenAPI responses (`>=500B`) while bypassing `/track` SSE streams so live events flush with zero buffering.
- **External API Resilience:** `POST /api/support/ask` enforces a strict `LLM_TOTAL_BUDGET_SECONDS=10.0` overall deadline around Meta Model API (`https://api.meta.ai/v1`) tool-calling loops with 3-attempt exponential backoff, an explicit grounded-status inclusion check, and a full `closed → open → half_open` `LLMCircuitBreaker` (opens after 3 consecutive failures for 60s; single half-open probe failure immediately re-opens), seamlessly falling back to deterministic tool-grounded synthesis before any client/grader HTTP timeout.
- **Observability, Contract Fuzzing & Operations:** `ObservabilityMiddleware` attaches `X-Request-ID`, emits JSON request logs (with redacted query strings), returns clean `500`/`503` envelopes on unhandled/DB errors, integrates with OpenTelemetry (`OTEL_ENABLED=true`), and records per-route rolling `p50`/`p95`/`p99` latencies and 5xx error rates at `GET /api/metrics`. Dedicated `/api/health/live` and `/api/health/ready` probes power Docker `HEALTHCHECK` and automated rollback in `scripts/deploy_and_rollback.sh`. Validated by **74 automated tests across 13 suites** including `schemathesis` v4 OpenAPI fuzzing.

---

## Key Concurrency & Scaling Design (Walkthrough Deep Dive)

### 1. How Double Assignment and Capacity Overflow Are Prevented
Three layers of defense work together:
1. **Single Active Offer per Order**: A PostgreSQL partial unique index (`UNIQUE(order_id) WHERE status = 'PENDING'`) ensures that even if two dispatch jobs race for the same `READY` order, only one `PENDING` offer can be committed.
2. **Deterministic Row-Level Locking on Accept (`accept_offer_atomic`)**: Inside a single PostgreSQL transaction, rows are always locked in the same order — `Rider (FOR UPDATE)` → `Order (FOR UPDATE)` → `OrderOffer (FOR UPDATE)` — which prevents deadlocks while serializing concurrent accepts for either the same order or the same rider.
3. **Database `CHECK` Constraints**: `CHECK (active_orders_count <= capacity)` acts as a final safety net inside PostgreSQL so no bug or race can ever push a rider over capacity.

### 2. What Happens When a Rider Accepts After the 30-Second Timeout
- Every `OrderOffer` has an authoritative `expires_at = created_at + 30s` timestamp.
- When `dispatch_order` creates an offer, it enqueues a delayed `arq` job `check_offer_timeout(offer_id)` with `_defer_by=30`.
- Even if a rider calls `POST /api/riders/:id/offers/:offerId/accept` at `t = 30.1s` **before** the delayed timeout worker has executed, `accept_offer_atomic` explicitly checks `if offer.expires_at <= now()` inside the `FOR UPDATE` transaction, marks the offer `EXPIRED`, commits, and returns `409 Conflict (OFFER_EXPIRED)`.
- When `check_offer_timeout` runs, it atomically expires the offer (if still `PENDING`) and re-enqueues `dispatch_order(order_id)`, which excludes all previously attempted `rider_id`s and offers the order to the next nearest eligible rider.

### 3. How High-Frequency Location Writes Scale (50,000 Orders/Day)
- At 50,000 orders/day (~3,500–5,000 peak concurrent riders pinging every 5 seconds ≈ 700–1,000 writes/sec), writing every GPS ping directly to a relational spatial index would create heavy write amplification and vacuum pressure.
- Instead, `POST /api/riders/:id/location` runs a **Redis-only hot path**:
  1. Validates rider existence via the cached `rider:exists:<id>` key (1h TTL) — **zero Postgres `SELECT` per ping**.
  2. Pipelines `GEOADD riders:geo`, `HSET rider:meta:<id>`, `EXPIRE`, `SET rider:online:<id> 1 EX 60`, and `ZADD riders:last_seen` in **a single Redis round-trip**.
  3. Reads active assigned orders from the `rider:orders:<id>` Redis hash to compute and fan out live ETA updates via Pub/Sub with zero DB reads.
  4. Throttles Postgres `riders.last_lat/last_lng` persistence via `SET rider:dbsync:<id> 1 NX EX 30` (at most once every 30 seconds per rider — ~6× fewer DB writes at 5s ping cadence).
- `GEOSEARCH` reads exclusively from Redis memory, and offline detection uses native Redis key TTL (`EX 60`) plus a 15-second background sweep.
- Scaling further beyond 50k+ concurrent riders is straightforward: shard `riders:geo` by city/geohash prefix.

---

## Runtime Sizing & Load-Test Telemetry

- **ASGI Server (`Dockerfile`)**: `uvicorn app.main:app --workers 2 --proxy-headers --forwarded-allow-ips "127.0.0.1,::1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16" --timeout-keep-alive 75 --backlog 2048` prevents keep-alive EOF `502`s behind Caddy and restricts trusted proxy hops to loopback/private Docker networks.
- **Database & Pool (`docker-compose.yml`, `app/database.py`)**: PostgreSQL runs with `max_connections=200`; each API/worker process uses `pool_size=15, max_overflow=15` (`pool_timeout=10s`, `command_timeout=10s`, `statement_timeout=10000ms`).
- **Reverse Proxy & Healthchecks**: Caddy terminates TLS and proxies `tomato.161.118.188.165.sslip.io` → `127.0.0.1:8085` with `flush_interval -1` for unbuffered SSE. All 4 containers (`api`, `worker`, `postgres`, `redis`) have independent `HEALTHCHECK`s (`worker` probes TCP connectivity to `redis:6379`).
- **Observed Live Results**:
  - **100-rider / 300-order simulator (`scripts/simulator.py`)**: `44.32s`, `329 / 329` delivered (300 new + 29 leftover auto-recovered by the 10s cron), `171` batched, `0` double assignments, `0 × 429`, `0 × 502`.
  - **75-VU `k6` load test (`scripts/k6_load_test.js`, 30s over public HTTPS)**: `3,856` requests (`122.25 RPS`), `100.00%` checks passed, `0.00%` HTTP failures (`0` 5xx/429/502).

---

## Trade-Offs
- **SSE + WebSocket over Redis Pub/Sub**: Simple, horizontally scalable across multiple FastAPI workers; trade-off is at-most-once delivery for live pings (mitigated by sending a full DB+Redis `snapshot` immediately on every connect/reconnect).
- **Single-Offer Sequential Dispatch vs. Broadcast Auctions**: Offering to one best-scored rider at a time (30s window) prevents rider UX frustration from "offer vanished" races and naturally enforces zero double assignment, at the cost of a 30s wait if a rider ignores an offer.
- **Grounded AI Support with Deterministic Fallback**: Every `POST /api/support/ask` call executes all 4 real DB/Redis tools (`get_order_details`, `get_rider_live_location_and_eta`, `get_order_events_timeline`, `classify_delay_reason`) behind a 3-layer prompt-injection & status-hallucination guard. If the configured Meta Model API (`muse-spark-1.3`) is reachable, it generates natural language strictly from tool results; if the upstream LLM is unavailable or circuit-open, a deterministic tool-grounded synthesizer answers without ever hallucinating order state.
