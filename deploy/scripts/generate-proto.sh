#!/usr/bin/env bash
# Generates the Go code beside the .proto files.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

files=$(find proto -name '*.proto' | LC_ALL=C sort)
# Remove old output first, so that a deleted .proto file leaves nothing behind.
find proto -name '*.pb.go' -delete
# shellcheck disable=SC2086 # one argument for each file
PATH="$root/bin:$PATH" "$root/bin/protoc" -I proto -I bin/include \
  --go_out=proto --go_opt=paths=source_relative \
  --go-grpc_out=proto --go-grpc_opt=paths=source_relative \
  $files
