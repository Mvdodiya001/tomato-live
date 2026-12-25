# Tomato Live — Production Operations Runbook

## 1. Automated PostgreSQL Backups
Backups are created using compressed `pg_dump` with SHA-256 verification and 14-day retention pruning via `scripts/backup_db.sh`.

Enable daily backups on `rmpro` via cron:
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
