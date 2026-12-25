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
| **G1** | Integration Tests for Dispatch Races & Concurrency | Done | `tests/test_dispatch_races.py`, `tests/test_core_flows.py` |
| **G2** | Load Simulator (200 orders + 100 moving riders) | Done | `scripts/simulator.py` |
| **Bonus 1** | Route Batching (2 compatible orders on one route to one rider, N+1-free) | Done | `app/services/dispatch.py` (`_is_order_batchable`) |
| **Bonus 2** | Surge-Aware Assignment (`GET /api/dispatch/surge`, 5s Redis cache) | Done | `app/services/geo.py`, `app/services/dispatch.py` |
| **Bonus 3** | Redis Sliding-Window Rate Limiting (per-bucket: auth, AI, location, API) | Done | `app/middleware.py` |
| **Prod** | Argon2id Auth, Structured JSON Logs, p95 Metrics, OTel, Circuit Breaker, Alembic, Backups & CI/CD | Done | `app/auth.py`, `app/logging_config.py`, `app/metrics.py`, `docs/OPERATIONS.md`, `.github/workflows/ci.yml` |

---

## Quick Start (Docker Compose — Recommended)

1. Copy the environment template and set your secrets (including `LLM_API_KEY` for Meta Llama API):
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
| `POST` | `/api/auth/register` | Register `customer`, `restaurant`, `rider`, or `admin` |
| `POST` | `/api/auth/login` | Login and obtain JWT Bearer token |
| `POST` | `/api/orders` | Create order (supports `Idempotency-Key` header) |
| `GET` | `/api/orders/{id}` | Fetch order JSON (`id`, `status`, `total`, `eta_minutes`, etc.) |
| `POST` | `/api/orders/{id}/status` | Transition order status (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` / `CANCELLED`) |
| `GET` | `/api/orders/{id}/track` | **SSE** live tracking stream (`Authorization: Bearer <token>` or `?token=<jwt>`) |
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
| `GET` | `/api/health/live` | Fast process liveness probe |
| `GET` | `/api/health/ready` | Readiness probe verifying PostgreSQL and Redis within strict timeouts |
| `GET` | `/api/metrics` | Rolling-window `p50`/`p95`/`p99` API latency per route & 5xx error rate |

### Realtime Tracking Channels (M5)

- **SSE (`GET /api/orders/{id}/track`)**: Emits an immediate `snapshot` event followed by real-time `status_update`, `rider_assigned`, and `rider_location` events with updated `eta_minutes`.
- **WebSocket (`WS /ws/orders/{id}/track?token=<jwt>`)**: Subscribes to the same Redis Pub/Sub channel (`order:track:{order_id}`) and pushes JSON frames with identical event shapes.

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

Or register manually via `POST /api/auth/register` with `role` in `["customer", "restaurant", "rider", "admin"]`.

---

## Running Tests, Live E2E Checks & Simulator

```bash
# Integration, Concurrency Race & Production Readiness Tests (14 tests)
.venv/bin/pytest -v

# Real-World Live Production Verification (10-point E2E check)
.venv/bin/python scripts/live_e2e_check.py --base-url https://tomato.161.118.188.165.sslip.io

# Load Simulator: 200 orders + 100 moving riders (G2)
.venv/bin/python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200

# k6 Load Test (75 concurrent VUs: 50 location pings, 15 order lifecycles, 10 surge/health)
docker run --rm -i grafana/k6 run -e BASE_URL=https://tomato.161.118.188.165.sslip.io - < scripts/k6_load_test.js
```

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

---

## AI Usage Log

- **Tools used:** Antigravity AI coding assistant for scaffolding, concurrency review, test generation, and documentation.
- **Verification:** All concurrency invariants (deterministic row locking, partial unique index, capacity check constraints, HMAC verification, and tool-grounded AI support) were reviewed line-by-line and validated against automated race tests and the 100-rider / 200-order simulator.
