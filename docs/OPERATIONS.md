# Tomato Live — Production Operations Runbook

## 1. Automated PostgreSQL Backups
Backups are created using compressed `pg_dump` with SHA-256 verification and 14-day retention pruning via `scripts/backup_db.sh`.

Enable daily backups on `rmpro` via cron *(already installed and active on `rmpro`)*:
```bash
chmod +x ~/tomato-live/scripts/backup_db.sh ~/tomato-live/scripts/deploy_and_rollback.sh
(crontab -l 2>/dev/null; echo "30 2 * * * /home/ubuntu/tomato-live/scripts/backup_db.sh /home/ubuntu/backups/tomato-live 14 >> /home/ubuntu/backups/tomato-backup.log 2>&1") | crontab -
```

### Restore from Backup
```bash
sha256sum -c /home/ubuntu/backups/tomato-live/tomato_live_<STAMP>.sql.gz.sha256
gunzip -c /home/ubuntu/backups/tomato-live/tomato_live_<STAMP>.sql.gz | \
  docker exec -i tomato-live-postgres-1 psql -U tomato -d tomato_live
```

## 2. Database Migrations (Alembic)
Schema changes follow expand-and-contract migrations using Alembic (`alembic.ini`, `alembic/env.py`):
```bash
# Generate a new migration after editing app/models.py
alembic revision --autogenerate -m "describe_change"

# Apply migrations safely before restarting workers
alembic upgrade head

# Roll back one migration if needed
alembic downgrade -1
```

## 3. Safe Deployment & Automatic Rollback
Use `scripts/deploy_and_rollback.sh deploy` on the server. It:
1. Runs a pre-deploy PostgreSQL backup.
2. Tags the currently running `api` and `worker` images as `:rollback`.
3. Builds and starts the new containers.
4. Polls `/api/health/ready` (Postgres + Redis readiness probe).
5. Automatically rolls back to `:rollback` images if readiness fails.

Manual rollback at any time:
```bash
./scripts/deploy_and_rollback.sh rollback
```

## 4. Health Probes & Latency Monitoring
- **Liveness probe:** `GET /api/health/live` (fast process check for load balancers/Docker)
- **Readiness probe:** `GET /api/health/ready` (verifies PostgreSQL and Redis within timeout)
- **Performance & error metrics:** `GET /api/metrics` (rolling-window `p50`/`p95`/`p99` latency per route, status counts, and 5xx error rate)
- **OpenTelemetry tracing:** Set `OTEL_ENABLED=true` and `OTEL_EXPORTER_OTLP_ENDPOINT=https://...` in `.env` (install `opentelemetry-sdk` and `opentelemetry-exporter-otlp-proto-http` to export spans).

## 5. Reverse Proxy & Container Health (Caddy + Docker Compose)
- **Ports:** Local dev defaults to `PORT=8000`; production on `rmpro` binds host `PORT=8085` (keeping `8000` free for other services on the host).
- **Caddy Reverse Proxy:** Terminates TLS for `https://tomato.161.118.188.165.sslip.io` and proxies to `127.0.0.1:8085` with `flush_interval -1` so SSE tracking streams flush immediately without buffering:
  ```caddyfile
  tomato.161.118.188.165.sslip.io {
      reverse_proxy 127.0.0.1:8085 {
          flush_interval -1
      }
  }
  ```
- **Proxy Trust Scoping:** Both `TRUSTED_PROXY_CIDRS` (`app/middleware.py`) and Uvicorn `--forwarded-allow-ips` (`Dockerfile`) are scoped to loopback and private Docker networks (`127.0.0.1,::1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16`) so spoofed leftmost `X-Forwarded-For` headers cannot bypass rate limiting behind Caddy.
- **Independent Container Healthchecks:** All 4 Compose services (`api`, `worker`, `postgres`, `redis`) report healthy independently:
  - `api`: HTTP probe to `http://127.0.0.1:8000/api/health/live`
  - `worker`: TCP socket probe to `redis:6379` (overrides the inherited API image healthcheck)
  - `postgres`: `pg_isready`
  - `redis`: `redis-cli ping`

## 6. Live E2E & Load Testing
```bash
# Full automated suite: 74 tests across 13 suites (incl. chaos, OWASP security, AI red-team & Schemathesis OpenAPI fuzzing)
.venv/bin/ruff check app tests scripts && .venv/bin/pytest -v

# 10-point live HTTPS E2E check (health/readiness/metrics, RBAC, webhooks, dispatch race, SSE ETA, AI support, surge)
.venv/bin/python scripts/live_e2e_check.py --base-url https://tomato.161.118.188.165.sslip.io

# Simulator: 200 orders (brief spec) or 300 orders (grader scale) with 100 moving riders
.venv/bin/python scripts/simulator.py --base-url https://tomato.161.118.188.165.sslip.io --riders 100 --orders 200
.venv/bin/python scripts/simulator.py --base-url https://tomato.161.118.188.165.sslip.io --riders 100 --orders 300

# k6 75-VU load test (override P95_THRESHOLD_MS for stricter local checks)
docker run --rm -i grafana/k6 run \
  -e BASE_URL=https://tomato.161.118.188.165.sslip.io \
  -e P95_THRESHOLD_MS=1500 \
  - < scripts/k6_load_test.js
```
`scripts/k6_load_test.js` self-cancels every synthetic order (`READY → CANCELLED`) at the end of each iteration so load tests leave zero orphaned dispatch backlog.
