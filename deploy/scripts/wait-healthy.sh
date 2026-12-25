#!/usr/bin/env bash
# Waits until every container of the project is healthy, or has finished its one
# job. (`docker compose up --wait` calls a container that finished a failure.)
set -euo pipefail

limit=${1:-420}
SECONDS=0
while :; do
  waiting="" failed="" count=0
  while IFS='|' read -r name state code health; do
    [ -n "$name" ] || continue
    count=$((count + 1))
    # A container that has one job is ready only when it has ended with success.
    case "$name:$state:$code" in
      *-init-1:exited:0 | *-migrate-1:exited:0) continue ;;
      *-init-1:running:* | *-migrate-1:running:*) waiting="$waiting $name"; continue ;;
    esac
    case "$state/$health" in
      running/healthy | running/none) ;;
      exited/*) failed="$failed $name" ;;
      *) waiting="$waiting $name" ;;
    esac
  done < <(docker ps -aq --filter label=com.docker.compose.project=chatapp | xargs docker inspect --format \
    '{{slice .Name 1}}|{{.State.Status}}|{{.State.ExitCode}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}')

  if [ -n "$failed" ]; then
    echo "Stopped:$failed. Look at: docker logs <name>" >&2
    exit 1
  fi
  if [ "$count" -gt 0 ] && [ -z "$waiting" ]; then
    echo "All $count containers are healthy or done, after waiting ${SECONDS}s."
    exit 0
  fi
  if [ "$SECONDS" -ge "$limit" ]; then
    echo "Not healthy after ${limit}s:$waiting" >&2
    exit 1
  fi
  sleep 2
done
