#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DOCKER_COMPOSE=$(command -v docker-compose >/dev/null && echo docker-compose || echo "docker compose")

cd "$SCRIPT_DIR/../compose"
$DOCKER_COMPOSE exec sql-client ./bin/sql-client.sh "$@"
