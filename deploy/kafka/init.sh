#!/usr/bin/env bash
# Creates the topics of topics.txt that do not exist yet.
set -euo pipefail

topics() { /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 "$@"; }

existing=$(topics --list)
while read -r name partitions hours; do
  case "$name" in ''|'#'*) continue ;; esac
  if grep -qxF "$name" <<<"$existing"; then
    continue
  fi
  topics --create --if-not-exists --topic "$name" --partitions "$partitions" \
    --replication-factor 1 --config "retention.ms=$((hours * 3600 * 1000))" </dev/null
done < /topics.txt
echo "topics are ready"
