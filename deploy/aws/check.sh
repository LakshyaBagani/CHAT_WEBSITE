#!/usr/bin/env bash
# Checks all of this without an AWS account, in about 4 minutes. It costs
# nothing. What cannot be checked on this computer is left out, and it says so.
#
# LOAD_SOURCE=<folder> takes a load tool that is not in test/load of this
# checkout.
set -euo pipefail
cd "$(dirname "$0")"
root=../..
load=${LOAD_SOURCE:-$root/test/load}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

step() { echo "== $*"; }
die() {
  echo "$*" >&2
  exit 1
}

step "This computer"
missing=''
for tool in terraform aws jq docker go git ssh python3 curl shasum gzip file; do
  command -v "$tool" >/dev/null || missing="$missing $tool"
done
[ -z "$missing" ] || die "Not installed:$missing"
terraform version -json | jq -e '.terraform_version | split(".")[0:2] | map(tonumber) | . >= [1, 11]' >/dev/null || die "Terraform must be 1.11 or later."
[[ $(aws --version 2>&1) = aws-cli/2.* ]] || die "The aws command must be version 2."
# images.sh needs it, because an image can be here for more than one processor.
for command in "image inspect" save; do
  # shellcheck disable=SC2086 # two words
  [[ $(docker $command --help 2>&1) = *--platform* ]] || die "Docker is too old: \"docker $command\" does not know --platform."
done
command -v uv >/dev/null || echo "LEFT OUT: uv is not installed, so there will be no charts after the test"
free=$(df -Pk . | awk 'NR == 2 { print int($4 / 1024 / 1024) }')
[ "$free" -ge 50 ] || die "Only $free GB are free here. The images and the evidence need up to 50."

step "Shell scripts"
for file in ./*.sh hosts/*.sh; do bash -n "$file"; done
if command -v shellcheck >/dev/null; then shellcheck -x ./*.sh hosts/*.sh; else echo "LEFT OUT: shellcheck is not installed"; fi

step "Terraform, with a stand-in for AWS"
terraform fmt -check -recursive .
for part in guard stack; do
  terraform -chdir=$part init -backend=false -input=false >/dev/null
  terraform -chdir=$part validate -no-color
done
terraform -chdir=guard test -no-color
if ! terraform -chdir=stack test -json -verbose >"$work/stack.json"; then
  jq -r 'select(."@level" == "error") | ."@message", (.diagnostic.detail // empty)' "$work/stack.json" >&2
  exit 1
fi
jq -r 'select(.type == "test_summary") | ."@message"' "$work/stack.json"

step "The dead-man switch, the settings of the machines and the operator's scripts, with stand-ins"
python3 -m unittest discover -s guard/lambda -p '*_test.py'
python3 -m unittest discover -s hosts -p '*_test.py'
# Six at a time: each has a folder of its own, and mostly waits for its scripts.
python3 -c 'import unittest
for tests in unittest.defaultTestLoader.loadTestsFromName("operator_test"):
    for test in tests: print(test.id())' >"$work/tests"
[ -s "$work/tests" ] || die "There are no tests of the operator's scripts."
xargs -n 1 -P 6 python3 -m unittest --quiet <"$work/tests"

step "The table of costs in the README"
./cost.sh >"$work/cost"
while IFS= read -r line; do
  grep -qxF -- "$line" README.md || die "The README does not have this line of cost.sh: $line"
done <"$work/cost"

step "The settings and secrets of every machine, made from what Terraform makes"
./images.sh versions >"$work/images.env"
# shellcheck source=/dev/null
. "$work/images.env"
for profile in pilot core climb break250 break250x axes250; do
  mkdir -p "$work/$profile"
  jq --arg run "$profile" 'select(.type == "test_state" and ."@testrun" == $run) | .test_state' "$work/stack.json" >"$work/state.json"
  jq .outputs.fleet.value "$work/state.json" >"$work/$profile/fleet.json"
  # The folder hosts/ as the machines get it: Terraform says which file goes where.
  jq -r '.root_module.resources[] | select(.address | startswith("aws_s3_object.hosts[")) | "\(.values.source) \(.index)"' "$work/state.json" |
    while read -r from to; do
      mkdir -p "$work/$profile/hosts/$(dirname "$to")"
      cp "stack/$from" "$work/$profile/hosts/$to"
    done
  for machine in $(jq -r '.hosts[].name' "$work/$profile/fleet.json"); do
    python3 "$work/$profile/hosts/render.py" "$work/$profile/fleet.json" "$machine" "$work/$profile/hosts/local" "$work/$profile/$machine"
  done
  for machine in app-1 cassandra-1 kafka-1 media-1 control; do
    folder=$work/$profile/$machine role=${machine%-*}
    jq -r --arg address "aws_s3_object.secrets[\"$role/secrets.env\"]" \
      '.root_module.resources[] | select(.address == $address) | .values.content' "$work/state.json" >"$folder/secrets.env"
    docker compose --env-file "$work/images.env" --env-file "$folder/host.env" --env-file "$folder/secrets.env" \
      --file "$work/$profile/hosts/$role.compose.yaml" --profile '*' config --format json >"$folder/compose.json"
  done
done
echo "$(jq -s 'map(.hosts | length) | add' "$work"/*/fleet.json) machines"

step "The load tool can read run.json and has a plan for each profile"
if [ -f "$load/go.mod" ]; then
  mkdir "$work/reader"
  cat >"$work/reader/main.go" <<'GO'
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

func main() {
	for _, path := range os.Args[1:] {
		s, err := site.Load(context.Background(), path)
		if err == nil {
			_, err = plan.New(s.Profile, s.Options)
		}
		if err == nil && s.Caps.Budget != "" {
			_, err = budget.Load(filepath.Join(filepath.Dir(path), "control", filepath.Base(s.Caps.Budget)))
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, path, err)
			os.Exit(1)
		}
		fmt.Printf("%s: %d workers, %d agents\n", s.Profile, len(s.Workers), len(s.Agents))
	}
}
GO
  # Go sees this file in the folder of the tool, but nothing is written there.
  jq -n --arg there "$(cd "$load" && pwd)/reader/main.go" --arg here "$work/reader/main.go" '{ Replace: { ($there): $here } }' >"$work/overlay.json"
  for profile in pilot core climb break250 break250x axes250; do
    # The tool looks up all names. Those of the stand-in databases do not exist.
    jq '.admin.redis[].addr = "10.0.3.6:6379" | .admin.postgres[].addr = "10.0.3.5:5432"' \
      "$work/$profile/control/run.json" >"$work/$profile/run.json"
  done
  (cd "$load" && go run -overlay "$work/overlay.json" ./reader "$work"/{pilot,core,climb,break250,break250x,axes250}/run.json)
else
  echo "LEFT OUT: there is no test/load in this checkout"
fi

step "Our services know each setting that they get, and get each that they need"
for file in "$work"/pilot/{app-1,control}/compose.json; do
  for container in $(jq -r '.services | to_entries[] | select(.value.image | startswith("load-test/")) | .key' "$file"); do
    service=${container%%-*}
    tags=$(find "$root/shared/config" "$root/services/$service/cmd" -name '*.go' ! -name '*_test.go' \
      -exec grep -hvE '^[[:space:]]*//' {} + | grep -oE 'env:"[A-Z0-9_]+"( default:)?')
    known=$(cut -d'"' -f2 <<<"$tags" | sort -u)
    given=$(jq -r --arg name "$container" '.services[$name].environment // {} | keys[]' "$file" | sort -u)
    for name in $(comm -13 <(echo "$known") <(echo "$given")); do
      case $name in
        GOMEMLIMIT) ;; # read by Go itself
        *) die "$container gets $name, but the code of $service does not read it" ;;
      esac
    done
    [ "$container" = "$service" ] || continue
    needed=$(grep -v default <<<"$tags" | cut -d'"' -f2 | sort -u)
    for name in $(comm -23 <(echo "$needed") <(echo "$given")); do die "$container needs $name"; done
  done
done

if ! docker info >/dev/null 2>&1; then
  echo "LEFT OUT: the files for Envoy and Prometheus, because Docker does not run"
  exit 0
fi
step "Envoy and Prometheus accept their files"
chmod -R a+rX "$work"
for profile in pilot break250 axes250; do
  docker run --rm --network none --volume "$work/$profile/app-1/envoy.yaml:/envoy.yaml:ro" \
    "$ENVOY_IMAGE" envoy --mode validate --log-level critical -c /envoy.yaml
  docker run --rm --network none --entrypoint promtool --volume "$work/$profile/control/prometheus.yaml:/prometheus.yaml:ro" \
    --volume "$work/$profile/hosts/local/alerts.yaml:/etc/prometheus/alerts.yaml:ro" "$PROMETHEUS_IMAGE" check config /prometheus.yaml
done

echo "All is well."
