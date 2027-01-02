#!/usr/bin/env bash
# The first part of the test, with almost no load. Nobody has tried such a fleet on AWS
# before, so this finds out in minutes whether it works at all. Run it on the control
# host; start.sh does, and deletes everything if it fails.
#
#   1. All machines and services answer (ready.sh)
#   2. Every disk that can fill up is watched, and is less than 80% full
#   3. Two and more people use every function: the end-to-end tests
#   4. Two people write for 4 minutes, and the audit finds nothing lost, nothing twice and
#      nothing in the wrong order
#
# It is a service of the system, so it goes on if the connection breaks. The same command
# again shows it, or its verdict. test.sh refuses to start without a PASS.
set -euo pipefail
fleet=/opt/load-test/fleet.json
first=/var/lib/load/first

if [ "${1:-}" != --service ]; then
  if [ ! -s $first/verdict ] && ! systemctl is-active --quiet first-look; then
    sudo systemd-run --quiet --collect --unit=first-look --property=OOMPolicy=continue --property=RuntimeMaxSec=45min \
      --property=EnvironmentFile=/opt/load-test/secrets/load.env bash "$0" --service
  fi
  seen=0
  while :; do
    over=''
    ended=''
    [ ! -s $first/verdict ] || over=yes # before the lines, so that the last ones are shown
    [ -n "$over" ] || systemctl is-active --quiet first-look || ended=yes
    lines=$(wc -l 2>/dev/null <$first/log) || lines=0
    [ "$lines" -le "$seen" ] || sed -n "$((seen + 1)),${lines}p" $first/log
    seen=$lines
    if [ -n "$over" ]; then
      cat $first/verdict
      grep -qx PASS $first/verdict && exit 0
      exit 1
    fi
    [ -z "$ended" ] || [ -s $first/verdict ] || { echo "first-look.sh has ended without a verdict. That is a no." && exit 1; }
    sleep 5
  done
fi

cd /var/lib/load
rm -rf $first
install -d -o load -g load -m 755 $first
exec >$first/log 2>&1
verdict() {
  echo "$1" >$first/verdict.new
  mv $first/verdict.new $first/verdict # never half of it
}
failed() {
  trap - EXIT
  systemctl stop load-monitor || true
  echo "== FAILED: $1"
  verdict "FAILED: $1"
  exit 1
}
trap 'failed "first-look.sh has stopped in the middle"' EXIT
step() { echo "== $(date -u +%T) $1"; }
as_load() { runuser --user load -- "$@"; }

step "1 of 4: does everything answer?"
ready.sh --wait || failed "not everything is ready"

step "2 of 4: is every disk watched?"
# What fleet.json gives to these machines must be in Prometheus, where the rule of the
# load tool looks. A disk that is missing there would fill up without anybody noticing.
jq -r '.hosts[] | select(.role == "bookie" or .role == "app" or .role == "kafka") | .name as $name | .disks[]? | "\($name) \(.mount)"' "$fleet" | LC_ALL=C sort >$first/disks
for path in /ledgers /journal /var/lib/chat-index; do
  grep -q " $path\$" $first/disks || failed "fleet.json has no machine with a disk for $path"
done
for try in {1..12}; do
  curl -fsS --max-time 10 --get --data-urlencode 'query=host_disk_used_bytes / host_disk_size_bytes < 0.8' http://127.0.0.1:9090/api/v1/query |
    jq -r '.data.result[].metric | "\(.host) \(.path)"' | LC_ALL=C sort >$first/watched || : >$first/watched
  missing=$(LC_ALL=C comm -23 $first/disks $first/watched)
  [ -n "$missing" ] || break
  [ "$try" = 12 ] || sleep 10
done
[ -z "$missing" ] || failed "these disks are not watched, or are 80% full: $(paste -sd, - <<<"$missing")"
echo "$(wc -l <$first/disks) disks are watched, and none is 80% full"

step "3 of 4: does every function work?"
addresses() { jq -r --argjson port "$1" '[.hosts[] | select(.role == "app") | "http://\(.ip):\($port)"] | join(",")' "$fleet"; }
tests=0
E2E_GATEWAYS=$(addresses 8080) E2E_USER_ADMINS=$(addresses 9106) E2E_NOTIFICATION_ADMINS=$(addresses 9110) \
  as_load /usr/local/bin/e2e -test.v -test.parallel 12 -test.timeout 10m >$first/functions.txt 2>&1 || tests=$?
grep -E '^(--- |    .*NOT CHECKED)' $first/functions.txt || true
[ "$tests" = 0 ] || { tail -n 40 $first/functions.txt && failed "not every function works"; }
# A program without tests also ends with 0.
for name in TestDirectMessagesAndTicks TestGroupMessages TestSendFile TestPushes TestCallOnTwoDevices TestGroupCall; do
  grep -q "^--- PASS: $name " $first/functions.txt || failed "$name did not run"
done

step "4 of 4: do two people lose anything?"
expires=$(jq -r '.expires_at // empty' "$fleet")
[ -n "$expires" ] || failed "nobody knows when the machines are deleted"
systemctl start load-monitor
as_load /usr/local/bin/load run -config run.json -profile pair -out $first/runs -expires "$expires" ||
  failed "the messages of two people"
systemctl stop load-monitor # waits until it has the last lines

trap - EXIT
step "all is well"
verdict PASS
