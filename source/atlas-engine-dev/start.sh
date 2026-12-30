#!/usr/bin/env bash
set -euo pipefail

# One-command portable startup for Atlas Engine (ATF-1) on any machine with Docker.
# Usage: bash source/atlas-engine-dev/start.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NETWORK="atlas-submission-network"
PG_NAME="atlas-submission-postgres"
S3_NAME="atlas-submission-storage"
WEB_NAME="atlas-submission-web"
PG_VOL="atlas-submission-pgdata"
S3_VOL="atlas-submission-objects"
PORT="${ATLAS_WEB_PORT:-19821}"
SCALE_ROWS="${ATLAS_SCALE_ROWS:-20000000}"

echo "==> [1/6] Checking Docker..."
docker info >/dev/null 2>&1 || { echo "ERROR: Docker is not running. Start Docker Desktop / dockerd first."; exit 1; }

# Load or generate local credentials (never committed to git)
ENV_FILE="${SCRIPT_DIR}/.env"
WEB_ENV_FILE="${SCRIPT_DIR}/web.local.env"
if [[ ! -f "${ENV_FILE}" ]]; then
  cat > "${ENV_FILE}" <<EOF
ATLAS_DB_PASSWORD=atlas_dev_local_pw
ATLAS_STORAGE_ACCESS=atlas_local_access
ATLAS_STORAGE_SECRET=atlas_local_secret_key_change_me
EOF
  echo "==> Created local ${ENV_FILE}"
fi
if [[ ! -f "${WEB_ENV_FILE}" ]]; then
  ADMIN_HASH="$(python3 -c "import hashlib; print(hashlib.sha256(b'atlas-local-demo').hexdigest())")"
  cat > "${WEB_ENV_FILE}" <<EOF
ATLAS_WEB_PORT=${PORT}
ATLAS_DB_HOST=postgres
ATLAS_DB_PASSWORD=atlas_dev_local_pw
ATLAS_STORAGE_ENDPOINT=storage:9000
ATLAS_STORAGE_ACCESS=atlas_local_access
ATLAS_STORAGE_SECRET=atlas_local_secret_key_change_me
ATLAS_WEB_ACCOUNTS={"admin":{"owner":"local-demo-workspace","role":"editor","team":"demo-team","sha256":"${ADMIN_HASH}"}}
PYTHONDONTWRITEBYTECODE=1
PYTHONPATH=/app/src
EOF
  echo "==> Created local ${WEB_ENV_FILE} (demo login: admin / atlas-local-demo)"
fi

# Read values safely
# shellcheck disable=SC1090
source "${ENV_FILE}"

echo "==> [2/6] Ensuring Docker network and volumes..."
docker network inspect "${NETWORK}" >/dev/null 2>&1 || docker network create "${NETWORK}" >/dev/null
docker volume inspect "${PG_VOL}" >/dev/null 2>&1 || docker volume create "${PG_VOL}" >/dev/null
docker volume inspect "${S3_VOL}" >/dev/null 2>&1 || docker volume create "${S3_VOL}" >/dev/null

echo "==> [3/6] Building Atlas images..."
docker build -t atlas-submission-storage:local -f "${SCRIPT_DIR}/Dockerfile.storage-submission" "${SCRIPT_DIR}"
docker build -t atlas-submission-web:local -f "${SCRIPT_DIR}/Dockerfile.submission" "${SCRIPT_DIR}"

echo "==> [4/6] Starting PostgreSQL, Object Storage, and Atlas Web..."
if ! docker ps --format '{{.Names}}' | grep -qx "${PG_NAME}"; then
  docker rm -f "${PG_NAME}" >/dev/null 2>&1 || true
  docker run -d --name "${PG_NAME}" --restart unless-stopped \
    --network "${NETWORK}" --network-alias postgres \
    -e POSTGRES_DB=atlas_dev \
    -e POSTGRES_USER=atlas_dev \
    -e POSTGRES_PASSWORD="${ATLAS_DB_PASSWORD}" \
    -v "${PG_VOL}:/var/lib/postgresql/data" \
    postgres:16-alpine >/dev/null
fi

docker rm -f "${S3_NAME}" >/dev/null 2>&1 || true
docker run -d --name "${S3_NAME}" --restart unless-stopped \
  --network "${NETWORK}" --network-alias storage \
  -p "127.0.0.1:19000:9000" \
  -v "${S3_VOL}:/data" \
  atlas-submission-storage:local >/dev/null

echo "    Waiting for PostgreSQL..."
for i in $(seq 1 30); do
  docker exec "${PG_NAME}" pg_isready -U atlas_dev -d atlas_dev >/dev/null 2>&1 && break
  sleep 1
done

docker rm -f "${WEB_NAME}" >/dev/null 2>&1 || true
docker run -d --name "${WEB_NAME}" --restart unless-stopped \
  --network "${NETWORK}" \
  -p "127.0.0.1:${PORT}:19821" \
  --env-file "${WEB_ENV_FILE}" \
  atlas-submission-web:local \
  sh -c "python -m atlas.migrate up && python -m atlas.init_dev && exec python -m atlas.webapp" >/dev/null

echo "==> [5/6] Waiting for Atlas health endpoint..."
for i in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:${PORT}/api/atlas/v1/health" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
curl -sf "http://127.0.0.1:${PORT}/api/atlas/v1/health" && echo ""

echo "==> [6/6] Ensuring demo workspace is seeded (ATLAS_SCALE_ROWS=${SCALE_ROWS})..."
docker exec -e "ATLAS_SCALE_ROWS=${SCALE_ROWS}" "${WEB_NAME}" python -m atlas.seed_demo

echo ""
echo "================================================================"
echo "  Atlas Engine (ATF-1) is running!"
echo "  URL:   http://127.0.0.1:${PORT}"
echo "  Login: admin / atlas-local-demo (or value in web.local.env)"
echo "================================================================"
