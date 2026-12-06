#!/usr/bin/env bash
# Arrête le cluster local.
#   ./scripts/stop.sh        -> arrête les conteneurs (redémarrage rapide avec start.sh)
#   ./scripts/stop.sh down   -> supprime les conteneurs et le réseau
# Dans les DEUX cas, le volume Kafka (olist-kafka-data) et le dossier projet sont CONSERVÉS :
# on n'utilise jamais « down -v ».
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ "${1:-}" == "down" ]]; then
  docker compose --profile streaming down
else
  docker compose --profile streaming stop
fi
docker compose --profile streaming ps -a
