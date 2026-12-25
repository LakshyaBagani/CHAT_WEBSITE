#!/usr/bin/env bash
# Makes a key pair (ES256, curve P-256) for signing login tokens, in
# deploy/keys/. The file name is the key id ("kid"), and the newest name sorts
# last: <kid>.pem is the private key, <kid>.pub.pem the public one.
#
#   generate-keys.sh        does nothing if there is a key already
#   generate-keys.sh --new  adds one more, for changing keys
set -euo pipefail

dir="$(cd "$(dirname "$0")/.." && pwd)/keys"
if [ "${1:-}" != "--new" ] && ls "$dir"/*.pub.pem >/dev/null 2>&1; then
  exit 0
fi

umask 077
mkdir -p "$dir"
kid=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e "$dir/$kid.pem" ]; then
  echo "There is already a key $kid; try again in a second" >&2
  exit 1
fi
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$dir/$kid.pem" 2>/dev/null
openssl pkey -in "$dir/$kid.pem" -pubout -out "$dir/$kid.pub.pem"
echo "deploy/keys: made key $kid"
