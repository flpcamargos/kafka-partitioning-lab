#!/usr/bin/env bash
# Cluster da série (3 brokers e 3 controllers, Kafka 4.4.0). Não mexe no compose.yaml da POC.
# Uso: scripts/series/cluster.sh up | down | reset
#   down e reset removem só os containers e volumes do projeto kafka-series, com os dados das demos.
. "$(dirname "$0")/lib.sh"
case "${1:-}" in
  up) dc up -d --wait ;;
  down) dc --profile demo --profile cdc --profile keda down -v ;;
  reset) dc --profile demo --profile cdc --profile keda down -v && dc up -d --wait ;;
  *) echo "uso: $0 up | down | reset" >&2; exit 1 ;;
esac
