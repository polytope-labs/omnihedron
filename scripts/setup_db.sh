#!/usr/bin/env bash
# setup_db.sh — Start PostgreSQL 17, load fixture data, write .env.test
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

# `db-init` waits for PostgreSQL, then runs tests/fixtures/load.sh unless the database already
# holds tables. After a fixture changes, start again from an empty database:
#   docker compose -f docker/docker-compose.yml down -v
echo "==> Starting PostgreSQL and loading fixture data..."
docker compose -f docker/docker-compose.yml run --rm db-init

cat > "$PROJECT_ROOT/.env.test" <<ENV
SCHEMA_NAME=app
DB_HOST=localhost
DB_PORT=5433
DB_USER=postgres
DB_PASS=postgres
DB_DATABASE=indexer
ENV
echo "==> Written .env.test"
