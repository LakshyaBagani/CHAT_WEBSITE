#!/bin/sh
# Makes the Go code of the two formats. Needs protoc, protoc-gen-go v1.36.12 and
# protoc-gen-go-grpc v1.6.2 in PATH.
set -e
cd "$(dirname "$0")"
protoc -I . -I ../../../bridge/src/main/proto \
  --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  records.proto ledgers.proto
