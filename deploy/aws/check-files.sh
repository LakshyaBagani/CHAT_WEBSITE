#!/usr/bin/env bash
# Envoy and Prometheus read the files that an app server and the control host of each
# profile get, in their real containers. It needs Docker with the two images, and Python:
# no Terraform, no account, and it fetches nothing. The fleet is the one of the tests in
# hosts/. check.sh does the same with the fleet that Terraform makes.
#
# The exit code is 0 only if both have accepted all files. It is 3 if nothing was checked.
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

version() { # as in deploy/compose.yaml, which the machines follow
  sed -n "s|^ *image: \($1:[^ ]*\).*|\1|p" ../compose.yaml | head -1
}
envoy=$(version envoyproxy/envoy) prometheus=$(version prom/prometheus)
docker info >/dev/null 2>&1 || { echo "NOT RUN: Docker does not run."; exit 3; }
for image in "$envoy" "$prometheus"; do
  docker image inspect "$image" >/dev/null 2>&1 || { echo "NOT RUN: the image $image is not here."; exit 3; }
done

PYTHONDONTWRITEBYTECODE=1 python3 - "$work" <<'PYTHON'
import os
import sys

sys.path.insert(0, "hosts")
from render_test import files, fleet

for profile in ("bk300", "bk200"):
    machines = fleet(profile, chat_lanes=True, chat_threads=4)
    for machine, name in (("app-1", "envoy.yaml"), ("control", "prometheus.yaml")):
        folder = os.path.join(sys.argv[1], profile)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, name), "w", encoding="utf-8") as f:
            f.write(files(machines, machine)[name])
PYTHON
cp ../observability/alerts.yaml "$work/"
chmod -R a+rX "$work"

for profile in bk300 bk200; do
  docker run --rm --pull never --network none --volume "$work/$profile/envoy.yaml:/envoy.yaml:ro" \
    "$envoy" envoy --mode validate --log-level critical -c /envoy.yaml
  docker run --rm --pull never --network none --entrypoint promtool --volume "$work/$profile/prometheus.yaml:/prometheus.yaml:ro" \
    --volume "$work/alerts.yaml:/etc/prometheus/alerts.yaml:ro" "$prometheus" check config /prometheus.yaml
  echo "ok: $envoy and $prometheus accept the files of $profile"
done
