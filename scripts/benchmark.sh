#!/usr/bin/env bash
set -euo pipefail

duration="${DURATION:-15s}"
cluster="n1:7001,n2:7001,n3:7001"

run() {
  local network="$1"
  shift
  docker run --rm --network "$network" event-streaming-broker:local "$@"
}

suite() {
  local network="$1" addresses="$2"
  echo "### batched, 1 KiB messages"
  run "$network" bench --addresses "$addresses" --topic batched --duration "$duration"
  echo "### one message at a time"
  run "$network" bench --addresses "$addresses" --topic single --duration "$duration" --producers 1 --in-flight 1 --linger 0s
}

serving_leader() {
  for node in n1 n2 n3; do
    docker logs "event-streaming-broker-$node-1" 2>&1 | grep 'serving as leader' | tail -1 || true
  done | sort | tail -1 | sed -E 's/.*"node":"([^"]+)".*/\1/'
}

cleanup() {
  docker rm -fv broker-bench >/dev/null 2>&1 || true
  docker network rm broker-bench >/dev/null 2>&1 || true
  docker compose -f deploy/compose.yaml down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "## One node"
docker network create broker-bench >/dev/null
docker run -d --name broker-bench --network broker-bench \
  -e BROKER_PEERS="n1=broker-bench:7101/broker-bench:7001" event-streaming-broker:local >/dev/null
until docker exec broker-bench /usr/local/bin/broker healthcheck >/dev/null 2>&1; do sleep 0.2; done
suite broker-bench broker-bench:7001

echo "## Three nodes"
docker compose -f deploy/compose.yaml up -d --wait >/dev/null 2>&1
suite event-streaming-broker_default "$cluster"

echo "## Leader killed under load"
for _ in 1 2 3; do
  run event-streaming-broker_default bench --addresses "$cluster" --topic failover --duration 8s &
  load=$!
  sleep 4
  leader="$(serving_leader)"
  docker kill "event-streaming-broker-$leader-1" >/dev/null
  wait "$load"
  docker start "event-streaming-broker-$leader-1" >/dev/null
  docker compose -f deploy/compose.yaml up -d --wait >/dev/null 2>&1
done
