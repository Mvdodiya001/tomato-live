#!/usr/bin/env bash
set -euo pipefail

# Safe deploy & rollback helper for Tomato Live on a Docker Compose host.
# Usage:
#   ./scripts/deploy_and_rollback.sh deploy
#   ./scripts/deploy_and_rollback.sh rollback

ACTION="${1:-deploy}"
HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:${PORT:-8085}/api/health/ready}"

case "$ACTION" in
  deploy)
    echo "[deploy] 1. Taking pre-deploy database backup..."
    ./scripts/backup_db.sh ./backups 14

    echo "[deploy] 2. Tagging current images as :rollback..."
    docker tag tomato-live-api:latest tomato-live-api:rollback 2>/dev/null || true
    docker tag tomato-live-worker:latest tomato-live-worker:rollback 2>/dev/null || true

    echo "[deploy] 3. Building and starting updated containers..."
    docker compose up -d --build api worker

    echo "[deploy] 4. Waiting for readiness probe (${HEALTH_URL})..."
    for i in $(seq 1 20); do
      if curl -sf "$HEALTH_URL" > /dev/null; then
        echo "[deploy] SUCCESS: Service is healthy and ready."
        exit 0
      fi
      sleep 2
    done

    echo "[deploy] ERROR: Readiness check failed! Initiating automatic rollback..."
    "$0" rollback
    exit 1
    ;;

  rollback)
    echo "[rollback] Restoring previous :rollback images..."
    docker tag tomato-live-api:rollback tomato-live-api:latest
    docker tag tomato-live-worker:rollback tomato-live-worker:latest
    docker compose up -d --no-build api worker
    echo "[rollback] Completed. Verify ${HEALTH_URL}."
    ;;

  *)
    echo "Usage: $0 {deploy|rollback}"
    exit 1
    ;;
esac
