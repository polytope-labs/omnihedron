#!/usr/bin/env bash
# start_services.sh — Build the Rust binary on the host, package into Docker,
#                     then start the query services via Docker Compose: one Rust
#                     and one TypeScript service for each of the three test schemas.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

ENV_FILE="$PROJECT_ROOT/.env.test"
if [ ! -f "$ENV_FILE" ]; then
  echo "ERROR: $ENV_FILE not found. Run scripts/setup_db.sh first."
  exit 1
fi
# shellcheck source=/dev/null
source "$ENV_FILE"
export SCHEMA_NAME

echo "==> Schema: $SCHEMA_NAME"

# 1. Build the release binary on the host
echo "==> Building Rust binary (cargo build --release)..."
cargo build --release --bin omnihedron

# 2. Build the Docker image (just copies the pre-built binary)
echo "==> Building Rust Docker image..."
docker compose -f docker/docker-compose.yml build omnihedron

# 3. Start one Rust and one TypeScript service per schema
echo "==> Starting omnihedron (3000, 3002, 3006) and subql-query-ts (3001, 3003, 3005)..."
docker compose -f docker/docker-compose.yml up -d \
  omnihedron omnihedron-edge omnihedron-omniplex \
  subql-query-ts subql-query-ts-edge subql-query-ts-omniplex

# 4. Wait for readiness
# The TypeScript service has no /health, so every service is asked a query.
wait_for() {
  local name="$1" url="$2" svc="$3" max=120 elapsed=0
  echo "==> Waiting for $name..."
  while ! curl -sf -X POST -H "Content-Type: application/json" \
            -d '{"query":"{ __typename }"}' "$url" -o /dev/null 2>/dev/null; do
    if [ "$elapsed" -ge "$max" ]; then
      echo "ERROR: $name not ready after ${max}s."
      docker compose -f docker/docker-compose.yml logs "$svc" --tail=40
      return 1
    fi
    sleep 2; elapsed=$((elapsed + 2))
  done
  echo "==> $name is ready."
}

wait_for "Rust service ($SCHEMA_NAME)"       "http://localhost:3000" "omnihedron"
wait_for "TypeScript service ($SCHEMA_NAME)" "http://localhost:3001" "subql-query-ts"
wait_for "Rust service (edge)"       "http://localhost:3002" "omnihedron-edge"
wait_for "TypeScript service (edge)" "http://localhost:3003" "subql-query-ts-edge"
wait_for "Rust service (omniplex)"       "http://localhost:3006" "omnihedron-omniplex"
wait_for "TypeScript service (omniplex)" "http://localhost:3005" "subql-query-ts-omniplex"

echo ""
echo "==> All services running."
echo "    Schema $SCHEMA_NAME : Rust http://localhost:3000   TS http://localhost:3001"
echo "    Schema edge : Rust http://localhost:3002   TS http://localhost:3003"
echo "    Schema omniplex : Rust http://localhost:3006   TS http://localhost:3005"
