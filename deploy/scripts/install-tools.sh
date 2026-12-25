#!/usr/bin/env bash
# Installs the code generators into bin/, at fixed versions.
set -euo pipefail

PROTOC_VERSION=36.2
GEN_GO_VERSION=v1.36.12
GEN_GRPC_VERSION=v1.6.2

root=$(cd "$(dirname "$0")/../.." && pwd)
bin="$root/bin"
want="protoc $PROTOC_VERSION, protoc-gen-go $GEN_GO_VERSION, protoc-gen-go-grpc $GEN_GRPC_VERSION"

if [ -f "$bin/.versions" ] && [ "$(cat "$bin/.versions")" = "$want" ]; then
  exit 0
fi

case "$(uname -s)-$(uname -m)" in
  Darwin-*)      asset=osx-universal_binary sum=83d0dc80672f53486f54299bca6177159f9cad1fd54d4d3143eeea53c4423e1b ;;
  Linux-x86_64)  asset=linux-x86_64         sum=121f6c7afe1d4d0e3ea6aab9432038599250134cbf4474cb1167d2c7decd4278 ;;
  Linux-aarch64) asset=linux-aarch_64       sum=8b8f18bd2b30346efbc698dd5a73dd7c805f3ef8380f6dfc95c768f3f1852f6a ;;
  *) echo "No pinned protoc for $(uname -s) $(uname -m)" >&2; exit 1 ;;
esac

mkdir -p "$bin"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

echo "Installing $want"
curl -fsSL --retry 3 --max-time 120 -o "$tmp/protoc.zip" \
  "https://github.com/protocolbuffers/protobuf/releases/download/v$PROTOC_VERSION/protoc-$PROTOC_VERSION-$asset.zip"
got=$(openssl dgst -sha256 -r "$tmp/protoc.zip" | cut -d' ' -f1)
if [ "$got" != "$sum" ]; then
  echo "protoc: checksum is $got, expected $sum" >&2
  exit 1
fi
unzip -q "$tmp/protoc.zip" -d "$tmp/protoc"
rm -rf "$bin/include"
mv "$tmp/protoc/bin/protoc" "$bin/protoc"
mv "$tmp/protoc/include" "$bin/include"

GOBIN="$bin" GOWORK=off go install "google.golang.org/protobuf/cmd/protoc-gen-go@$GEN_GO_VERSION"
GOBIN="$bin" GOWORK=off go install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@$GEN_GRPC_VERSION"
echo "$want" > "$bin/.versions"
