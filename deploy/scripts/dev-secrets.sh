#!/usr/bin/env bash
# Writes deploy/.env from deploy/.env.example, with a random value for each
# empty one. Values that are already in .env stay as they are.
set -euo pipefail

cd "$(dirname "$0")/.."
umask 077
touch .env
[ -z "$(tail -c1 .env)" ] || echo >> .env # the last line must be complete

while IFS='=' read -r name value; do
  case "$name" in ''|'#'*) continue ;; esac
  grep -q "^$name=" .env && continue
  echo "$name=${value:-$(openssl rand -hex 24)}" >> .env
  echo "deploy/.env: added $name"
done < .env.example
