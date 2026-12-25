#!/usr/bin/env bash
set -euo pipefail

# Automated PostgreSQL backup script for Tomato Live (Docker Compose).
# Usage: ./scripts/backup_db.sh [BACKUP_DIR] [RETENTION_DAYS]
# Recommended cron (daily 02:30 UTC):
#   30 2 * * * /home/ubuntu/tomato-live/scripts/backup_db.sh /home/ubuntu/backups/tomato-live 14 >> /var/log/tomato-backup.log 2>&1

BACKUP_DIR="${1:-./backups}"
RETENTION_DAYS="${2:-14}"
CONTAINER_NAME="${POSTGRES_CONTAINER:-tomato-live-postgres-1}"
DB_USER="${POSTGRES_USER:-tomato}"
DB_NAME="${POSTGRES_DB:-tomato_live}"

mkdir -p "$BACKUP_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_FILE="${BACKUP_DIR}/tomato_live_${STAMP}.sql.gz"

echo "[backup] Dumping ${DB_NAME} from ${CONTAINER_NAME} -> ${OUT_FILE}"
docker exec "$CONTAINER_NAME" pg_dump -U "$DB_USER" -d "$DB_NAME" --no-owner --no-acl | gzip -9 > "$OUT_FILE"
sha256sum "$OUT_FILE" > "${OUT_FILE}.sha256"

# Prune backups older than RETENTION_DAYS
find "$BACKUP_DIR" -type f -name "tomato_live_*.sql.gz*" -mtime +"$RETENTION_DAYS" -delete
echo "[backup] Completed successfully ($(du -h "$OUT_FILE" | cut -f1))"
