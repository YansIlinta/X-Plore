#!/usr/bin/env bash
set -euo pipefail
repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Operator-only initialization, never invoked by a producer or exporter.
docker compose -f "$repo_dir/deploy/lab16g/r03/compose.yml" exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
 --bootstrap-server kafka-1:19092 --create --if-not-exists --topic "${XPLORE_KAFKA_TOPIC:-xplore.events.v1}" \
 --partitions 12 --replication-factor 3 --config min.insync.replicas=2 --config unclean.leader.election.enable=false \
 --config cleanup.policy=delete --config retention.ms=604800000
docker compose -f "$repo_dir/deploy/lab16g/r03/compose.yml" exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
 --bootstrap-server kafka-1:19092 --describe --topic "${XPLORE_KAFKA_TOPIC:-xplore.events.v1}"
