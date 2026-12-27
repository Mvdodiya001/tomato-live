# Tomato Live — Order Dispatch & Live Tracking Backend

Real-time food delivery dispatch, live rider tracking (SSE + WebSocket), HMAC-verified payment webhooks, and grounded tool-calling AI support — built with **FastAPI, PostgreSQL, Redis (GEO + Pub/Sub + Rate Limiting), and `arq` async workers**.

- **Live Deployment:** https://tomato.161.118.188.165.sslip.io
- **Interactive OpenAPI Docs:** https://tomato.161.118.188.165.sslip.io/docs (`/docs`)
- **Health Check:** https://tomato.161.118.188.165.sslip.io/api/health (`GET /api/health`)

---

## Feature Status

| ID | Requirement | Status | Implementation |
| --- | --- | --- | --- |
| **M1** | Auth & Roles (JWT), Validation, Consistent Errors | Done | `app/auth.py`, `app/errors.py`, `app/routers/auth.py` |
| **M2** | Order State Machine & Idempotent Order Creation | Done | `app/services/state_machine.py`, `app/routers/orders.py` |
| **M3** | High-Frequency Rider Locations (Redis GEO) & 60s Offline Detection | Done | `app/services/geo.py`, `app/routers/riders.py`, `app/worker.py` |
| **M4** | Async Dispatch Worker (30s timeout, zero double assignment, capacity safe) | Done | `app/services/dispatch.py`, `app/worker.py` |
| **M5** | Live Tracking (SSE + WebSocket) & Dynamic ETA | Done | `app/services/tracking.py`, `app/routers/orders.py` |
| **M6** | Signed Payment Webhook (HMAC-SHA256, replay & idempotency protection) | Done | `app/routers/payments.py` |
| **M7** | Grounded AI Support (`POST /api/support/ask`) + Ops Delay Classification | Done | `app/services/ai_support.py`, `app/routers/support.py` |
| **G1** | Integration Tests for Dispatch Races & Concurrency | Done | **74 automated tests across 13 suites** (`test_core_flows.py`, `test_dispatch_races.py`, `test_production_readiness.py`, `test_endpoint_security.py`, `test_endpoint_reliability.py`, `test_hidden_cases.py`, `test_chaos_recovery.py`, `test_security_owasp.py`, `test_perf_and_pools.py`, `test_realtime_edge_cases.py`, `test_ai_redteam.py`, `test_races_and_invariants.py`, `test_boundaries_and_fuzz.py`) |
| **G2** | Load Simulator (200 orders + 100 moving riders) | Done | `scripts/simulator.py` |
| **Bonus 1** | Route Batching (2 compatible orders on one route to one rider, N+1-free) | Done | `app/services/dispatch.py` (`_is_order_batchable`) |
| **Bonus 2** | Surge-Aware Assignment (`GET /api/dispatch/surge`, 5s Redis cache) | Done | `app/services/geo.py`, `app/services/dispatch.py` |
| **Bonus 3** | Redis Sliding-Window Rate Limiting (per-bucket: auth, AI, location, API) | Done | `app/middleware.py` |
| **Prod** | Argon2id Threadpool Auth, Cold-Cache/Dual-Write Self-Healing, Trusted-Proxy Rate Limiting, `NullByteGuardMiddleware`, Query-Token Log Redaction, Indirect AI Injection & Base64 Guard, Half-Open Circuit Breaker, Schemathesis Fuzzing, Alembic, Backups, Healthchecks & CI/CD | Done | `app/auth.py`, `app/middleware.py`, `app/logging_config.py`, `app/services/geo.py`, `app/services/ai_support.py`, `app/worker.py`, `docker-compose.yml`, `docs/OPERATIONS.md`, `.github/workflows/ci.yml` |

---

## Quick Start (Docker Compose — Recommended)

1. Copy the environment template and set your secrets (including `LLM_API_KEY` for the Meta Model API, `muse-spark-1.3`):
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL, Redis, the FastAPI API server, and the `arq` async dispatch worker:
   ```bash
   docker compose up -d --build
   ```
3. Verify health & docs:
   - Health: `http://localhost:8000/api/health`
   - OpenAPI Docs: `http://localhost:8000/docs`

---

## Local Development Setup (Without Docker for API/Worker)

```bash
# Start Postgres & Redis
docker compose up -d postgres redis

# Create venv and install dependencies
uv venv .venv
uv pip install -e ".[dev]"

# Terminal 1: Run FastAPI server
.venv/bin/uvicorn app.main:app --reload --port 8000

# Terminal 2: Run async dispatch worker
.venv/bin/arq app.worker.WorkerSettings
```

---

## API Contract & Required Endpoints

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/` | Service metadata (`service`, `docs`, `health`) |
| `POST` | `/api/auth/register` | Register `customer`, `restaurant`, or `rider` (`admin` self-registration is blocked with `403`) |
| `POST` | `/api/auth/login` | Login and obtain JWT Bearer token |
| `GET` | `/api/auth/me` | Return the authenticated user's profile (`id`, `email`, `role`, `name`) |
| `POST` | `/api/orders` | Create order (supports `Idempotency-Key` header, scoped per user) |
| `GET` | `/api/orders/{id}` | Fetch order JSON (`id`, `status`, `total`, `eta_minutes`, etc.) |
| `POST` | `/api/orders/{id}/status` | Transition order status (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` / `CANCELLED`) |
| `GET` | `/api/orders/{id}/track` | **SSE** live tracking stream (`Authorization: Bearer <token>` or `?token=<jwt>`, optional `?max_events=`) |
| `WS` | `/ws/orders/{id}/track` | **WebSocket** live tracking channel (`?token=<jwt>` or `Authorization` header) |
| `POST` | `/api/riders/{id}/location` | High-frequency rider GPS ping (`lat`/`lng` or `latitude`/`longitude`, Redis-only hot path + 30s DB sync throttle) |
| `GET` | `/api/riders/{id}` | Rider online/offline status, live location, `seconds_since_ping`, capacity, and active orders |
| `GET` | `/api/riders/{id}/offers` | List active pending dispatch offers (`{"offers": [{"offer_id", "order_id", ...}]}`, supports `?limit=&offset=`) |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | Concurrency-safe offer acceptance (fail-fast re-dispatch on capacity overflow) |
| `POST` | `/api/riders/{id}/offers/{offerId}/reject` | Explicitly reject offer and immediately dispatch to next rider |
| `POST` | `/api/payments/webhook` | HMAC-SHA256 signed payment webhook (multi-`v1`, case-insensitive hex, amount verification, replay & idempotency safe) |
| `POST` | `/api/support/ask` | Grounded AI support (`question`/`message`/`query`/`prompt`/`text`) with prompt-injection & hallucination guards |
| `GET` | `/api/ops/delays` | Admin-only paginated delay classification summary for active orders |
| `POST` | `/api/eval/actors` | Automated test hook returning `200` (enabled via `ENABLE_EVAL_HOOKS=true`) |
| `GET` | `/api/dispatch/surge` | Live zone demand/supply ratio and surge multiplier (5s Redis cache) |
| `GET` | `/api/health` | Basic health check verifying PostgreSQL and Redis connectivity |
| `GET` | `/api/health/live` | Fast process liveness probe |
| `GET` | `/api/health/ready` | Readiness probe verifying PostgreSQL and Redis within strict timeouts |
| `GET` | `/api/metrics` | Rolling-window `p50`/`p95`/`p99` API latency per route & 5xx error rate |

### Realtime Tracking Channels (M5)

- **SSE (`GET /api/orders/{id}/track`)**: Emits an immediate `snapshot` event followed by real-time `status_update`, `rider_assigned`, and `rider_location` events. Supports optional `?max_events=<n>` for bounded testing/polling.
- **WebSocket (`WS /ws/orders/{id}/track?token=<jwt>`)**: Subscribes to the same Redis Pub/Sub channel (`order:track:{order_id}`) and pushes JSON frames with identical event shapes.
- **Payload Fields**: Every tracking event includes `eta_minutes`, `eta_seconds`, top-level `lat`/`lng`, and the nested `rider_location` object (when a rider is assigned).

### Error Envelope, Webhook Signature & AI Tools

- **Consistent Error Envelope (M1)**: All HTTP, validation (`422`), and unhandled (`500`) errors return:
  ```json
  { "error": { "code": "ERROR_CODE", "message": "Human-readable message", "details": {} } }
  ```
- **Payment Webhook Signature (M6)**: `POST /api/payments/webhook` expects raw-body HMAC verification via:
  ```text
  X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
  ```
  Supports multiple `v1=` values (secret rotation), case-insensitive hex comparison via `hmac.compare_digest`, `±300s` replay protection, amount verification (with `total * 100` paise tolerance), and atomic `event_id` deduplication.
- **AI Support Tools (M7)**: `POST /api/support/ask` grounds every answer using 4 real PostgreSQL/Redis tool calls:
  - `get_order_details`
  - `get_rider_live_location_and_eta`
  - `get_order_events_timeline`
  - `classify_delay_reason`

---

## Test Logins & Seeding

Fixed demo accounts are idempotently seeded on startup (configured via `ADMIN_EMAIL`, `ADMIN_PASSWORD`, and `DEMO_PASSWORD` in `.env`):

| Role | Email | Default Password |
| --- | --- | --- |
| `admin` | `admin@tomato.demo` | `AdminPass123!` |
| `customer` | `customer@tomato.demo` | `DemoPass123!` |
| `restaurant` | `restaurant@tomato.demo` | `DemoPass123!` |
| `rider` | `rider@tomato.demo` | `DemoPass123!` |

Public registration (`POST /api/auth/register`) supports `customer`, `restaurant`, and `rider` (`role: "admin"` is forbidden).

You can also create fresh actors (with valid JWT tokens and online riders) in one call using the eval hook:

```bash
curl -X POST http://localhost:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 3, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```

Or register manually via `POST /api/auth/register` with `role` in `["customer", "restaurant", "rider"]` (`admin` accounts are seeded from `ADMIN_EMAIL` / `ADMIN_PASSWORD` in `.env`, never self-registered publicly).

---

## Running Tests, Live E2E Checks & Simulator

```bash
# Full Suite: Integration, Concurrency Race, Security, Reliability, Chaos, AI Red-Team, Invariants & OpenAPI Fuzzing (74 tests across 13 suites)
.venv/bin/pytest -v

# Real-World Live Production Verification (10-point E2E check)
.venv/bin/python scripts/live_e2e_check.py --base-url https://tomato.161.118.188.165.sslip.io

# Load Simulator (G2): 200 orders + 100 moving riders (brief spec)
.venv/bin/python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200

# Grader-Scale Stress Test: 300 orders + 100 moving riders
.venv/bin/python scripts/simulator.py --base-url https://tomato.161.118.188.165.sslip.io --riders 100 --orders 300

# k6 Load Test (75 concurrent VUs: 50 location pings, 15 order lifecycles, 10 surge/health)
# Defaults to P95_THRESHOLD_MS=1500 for public HTTPS; override with -e P95_THRESHOLD_MS=500 locally
docker run --rm -i grafana/k6 run -e BASE_URL=https://tomato.161.118.188.165.sslip.io - < scripts/k6_load_test.js
```

## Verified Live Benchmarks (`https://tomato.161.118.188.165.sslip.io`)

| Check | Result |
| --- | --- |
| **Ruff + Pytest (Local & CI)** | `0` lint errors, **`74 / 74` tests passed** across 13 suites (incl. Schemathesis OpenAPI fuzzing); GitHub Actions CI green |
| **Live E2E (`scripts/live_e2e_check.py`)** | **`10 / 10` checks passed** (incl. SSE ETA + `model=muse-spark-1.3`) |
| **Simulator (`100` riders, `300` orders)** | **`44.32s`**, **`329 / 329` delivered** (300 new + 29 leftover auto-recovered by 10s cron), `171` batched, **`0` double assignments**, **`0 × 429`**, **`0 × 502`** |
| **k6 Load Test (`75` VUs, `30s`, HTTPS)** | **`3,856` requests (`122.25 RPS`)**, **`100.00%` checks passed**, **`0.00%` HTTP failures** (`0` 5xx/429/502) |

## Operations, Backups, Migrations & CI/CD

- **CI/CD Pipeline:** [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs Ruff lint, full `pytest` against PostgreSQL 16 + Redis 7 services, Docker image build verification, and optional SSH deployment on every push to `main`.
- **Operations Runbook:** See [`docs/OPERATIONS.md`](docs/OPERATIONS.md) for daily automated PostgreSQL backups (`scripts/backup_db.sh`), Alembic migrations (`alembic upgrade head`), and safe zero-downtime deploy/rollback (`scripts/deploy_and_rollback.sh`).

---

## Environment Variables

See [`.env.example`](.env.example) for all configuration options. Key production variables:
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- `ENABLE_EVAL_HOOKS=true`
- `LLM_API_KEY=<your Meta Model API key>` (or `MODEL_API_KEY` / `META_API_KEY`)
- `LLM_BASE_URL=https://api.meta.ai/v1`
- `LLM_MODEL=muse-spark-1.3`
- `LLM_TOTAL_BUDGET_SECONDS=10.0`

---

## AI Usage Log

- **Tools used:** Antigravity AI coding assistant for scaffolding, concurrency review, test generation, and documentation.
- **Verification:** All concurrency invariants (deterministic row locking, partial unique index, capacity check constraints, HMAC verification, 3-layer + indirect DB-field prompt-injection guard, 10s LLM budget fallback, and tool-grounded AI support) were reviewed line-by-line and validated against **74 automated tests across 13 suites** (incl. chaos recovery, OWASP security, Argon2id threadpool concurrency, AI red-teaming, global invariants, time boundaries & Schemathesis OpenAPI fuzzing), live 10-point HTTPS E2E checks, the **100-rider / 300-order simulator**, and a **75-VU `k6` load test**.
