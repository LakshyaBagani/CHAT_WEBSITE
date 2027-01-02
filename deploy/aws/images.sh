#!/usr/bin/env bash
# Makes everything that the machines run and copies it to the bucket. They have
# no internet, so they can get it from nowhere else.
#
#   images.sh build    our 8 services and the load tool, from this checkout
#   images.sh pull     all others, in the versions of deploy/compose.yaml
#   images.sh save     one archive for each kind of machine, in .run/images
#   images.sh upload   to the bucket, which arm.sh makes. Only this needs AWS
#   images.sh          all four
#   images.sh versions shows the versions, and does nothing else
#
# "build" needs the bridge: mvn --file services/chat/bridge/pom.xml package
#
# LOAD_BINARY=<file> takes a load tool that was built somewhere else.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
out=$here/.run/images
platform=linux/arm64
mkdir -p "$out/bin"

die() {
  echo "$*" >&2
  exit 1
}

services=(chat connection user group presence media notification call)
tag=$(git -C "$root" rev-parse --short=12 HEAD)
[ -z "$(git -C "$root" status --porcelain -- shared proto services deploy/image)" ] || tag=$tag-changed

# version <image>: the only one that deploy/compose.yaml names
version() {
  local found
  found=$(sed -n "s|^ *image: \($1:[^ ]*\).*|\1|p" "$root/deploy/compose.yaml" | sort -u)
  [ "$(wc -l <<<"$found")" -eq 1 ] && [ -n "$found" ] || die "expected one version of $1 in deploy/compose.yaml"
  echo "$found"
}
envoy=$(version envoyproxy/envoy) kafka=$(version apache/kafka)
zookeeper=$(version zookeeper) livekit=$(version livekit/livekit-server) coturn=$(version coturn/coturn)
postgres=$(version postgres) prometheus=$(version prom/prometheus) grafana=$(version grafana/grafana)

# The bridge that was measured, but for a comment. Another one needs a new measurement.
bridge=87daa97af510e36d86927b4af9847feba5e596dcf5f122c113ffe4bf0713969e
roles=(app bookie kafka media control)

ours() { for s in "$@"; do echo "load-test/$s:$tag"; done; }
# images_of <kind of machine>, as its compose file in hosts/ needs them
images_of() {
  case $1 in
    app) echo "$envoy" && ours "${services[@]}" bookkeeper ;;
    bookie) ours bookkeeper ;;
    kafka) echo "$kafka" && echo "$zookeeper" ;;
    media) echo "$livekit" && echo "$coturn" ;;
    # Kafka, ZooKeeper, PostgreSQL and BookKeeper only for their command line tools.
    control) echo "$prometheus" && echo "$grafana" && echo "$postgres" && echo "$kafka" && echo "$zookeeper" &&
      ours chat user group media notification bookkeeper ;;
  esac
}

# versions prints images.env, from which the compose files in hosts/ take them.
versions() {
  cat <<ENV
ENVOY_IMAGE=$envoy
KAFKA_IMAGE=$kafka
ZOOKEEPER_IMAGE=$zookeeper
LIVEKIT_IMAGE=$livekit
COTURN_IMAGE=$coturn
POSTGRES_IMAGE=$postgres
PROMETHEUS_IMAGE=$prometheus
GRAFANA_IMAGE=$grafana
SERVICES_TAG=$tag
ENV
}

build() {
  # Without the first nothing would start: ElastiCache takes only TLS here.
  # CHAT_BALANCE_AFTER stands for masters that even out by themselves. CHAT_RELAY and
  # CHAT_PLAIN_PROVES are on by themselves, and no file here sets them.
  for setting in REDIS_TLS LOG_SLOW_MS CHAT_BALANCE_AFTER CHAT_FANOUT_CALLS CHAT_KEEP_HISTORY CHAT_LANES CONN_LANES CHAT_RELAY CHAT_PLAIN_PROVES; do
    grep -rqF "\"$setting\"" --include='*.go' "$root/shared" "$root/services" ||
      die "The services do not know the setting $setting yet. Merge that change first."
  done
  for s in "${services[@]}"; do
    docker build --quiet --platform "$platform" --build-arg "SERVICE=$s" --tag "load-test/$s:$tag" \
      --file "$root/deploy/image/Dockerfile" "$root" >/dev/null
    echo "built load-test/$s:$tag"
  done
  build_bookkeeper
  if [ -n "${LOAD_BINARY:-}" ]; then
    cp "$LOAD_BINARY" "$out/bin/load"
  elif [ -d "$root/test/load/cmd/load" ]; then
    (cd "$root/test/load" && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o "$out/bin/load" ./cmd/load)
  else
    die "There is no load tool in test/load of this checkout. Merge it first, or set LOAD_BINARY."
  fi
  file "$out/bin/load" | grep 'ELF 64-bit' | grep aarch64 | grep -q 'statically linked' ||
    die "The load tool is not a static program for Linux on ARM."
  echo "built the load tool"
}

build_bookkeeper() {
  local jar=$root/services/chat/bridge/target/bridge-1.jar
  [ -f "$jar" ] || die "There is no bridge yet: mvn --file services/chat/bridge/pom.xml package"
  shasum -a 256 --check --status <<<"$bridge  $jar" || die "$jar is not the bridge that was measured."
  docker build --quiet --platform "$platform" --tag "load-test/bookkeeper:$tag" --file "$root/deploy/image/bookkeeper.Dockerfile" "$root" >/dev/null
  # first-look.sh starts these on the control host. Everywhere else they run on the computer of a developer.
  (cd "$root/test/e2e" && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go test -c -trimpath -tags e2e -o "$out/bin/e2e" .)
  echo "built load-test/bookkeeper:$tag and the end-to-end tests"
}

# download <file> <sha256> <address>
download() {
  if ! [ -f "$out/bin/$1" ] || ! shasum -a 256 --check --status <<<"$2  $out/bin/$1"; then
    curl -fsSL --output "$out/bin/$1" "$3"
    shasum -a 256 --check --status <<<"$2  $out/bin/$1" || die "$1 is not the file we expect"
  fi
  echo "have $1"
}

pull() {
  local image
  for image in "$envoy" "$kafka" "$zookeeper" "$livekit" "$coturn" "$postgres" "$prometheus" "$grafana"; do
    docker pull --quiet --platform "$platform" "$image"
  done
  # Amazon Linux has Docker, but not its compose command.
  download docker-compose e169103deb35aa6633a78eca0a2a0658275d573dd689a33c839c71badfa00cce \
    https://github.com/docker/compose/releases/download/v5.8.1/docker-compose-linux-aarch64
  # Shows the numbers of Kafka to Prometheus.
  download jmx-exporter.jar 0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9 \
    https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar
}

save() {
  local role image images
  for role in "${roles[@]}"; do
    images=$(images_of "$role")
    for image in $images; do
      [ "$(docker image inspect --platform "$platform" --format '{{.Os}}/{{.Architecture}}' "$image" 2>/dev/null)" = "$platform" ] ||
        die "$image is not here for $platform. Run images.sh build and pull."
    done
    # shellcheck disable=SC2086 # one word for each image
    docker save --platform "$platform" $images | gzip >"$out/$role.tar.gz.new"
    mv "$out/$role.tar.gz.new" "$out/$role.tar.gz"
    echo "saved $(du -h "$out/$role.tar.gz" | cut -f1) for $role"
  done
  versions >"$out/images.env"
}

upload() {
  . "$here/session.sh"
  prepared_run
  [ "$(versions)" = "$(cat "$out/images.env")" ] || die "The archives are from another version than this checkout. Run images.sh save."
  for file in "${roles[@]}"; do [ -s "$out/$file.tar.gz" ] || die "$file.tar.gz is missing. Run images.sh save."; done
  for file in load docker-compose jmx-exporter.jar e2e; do [ -s "$out/bin/$file" ] || die "$file is missing. Run images.sh build and pull."; done
  aws s3 sync --no-progress --exclude '*.new' "$out" "s3://$bucket/images"
}

case ${1:-all} in
  versions | build | pull | save | upload) "$1" ;;
  all)
    # Before the long part: are we logged in, and has arm.sh made the bucket?
    (. "$here/session.sh"; prepared_run)
    # One line each. With && between them a step would go on after an error in its
    # middle, and an old load tool or half an archive could be uploaded.
    build
    pull
    save
    upload
    ;;
  *) die "unknown step $1" ;;
esac
