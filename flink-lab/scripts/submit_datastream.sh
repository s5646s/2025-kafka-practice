#!/usr/bin/env bash
set -euo pipefail

MODE=${1:-docker}
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DOCKER_COMPOSE=$(command -v docker-compose >/dev/null && echo docker-compose || echo "docker compose")

case "$MODE" in
  docker)
    cd "$SCRIPT_DIR/../compose"
    $DOCKER_COMPOSE exec jobmanager flink run -c com.example.datastream.SocketWordCount /opt/flink/usrlib/datastream-all.jar --hostname host.docker.internal --port 9999
    ;;
  local)
    cd "$SCRIPT_DIR/.."
    ./gradlew :jobs:datastream:runShadow --args="--hostname localhost --port 9999"
    ;;
  *)
    echo "Usage: $0 [docker|local]"
    exit 1
    ;;
 esac
