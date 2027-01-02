#!/usr/bin/env bash
# The test itself. Run it on the control host when ready.sh is content.
#
#   test.sh                     the plan that belongs to the profile of the fleet
#   test.sh -skew -reconnect    with optional parts: "load run -h" lists them
#
# It watches all machines, runs the plan, fetches the last log lines and writes
# the report. It is a service of the system, so it goes on if the connection to
# this host breaks. If the load tool crashes, it is started again and goes on with
# the same run, at most twice. To end it early, but in order, which takes some
# minutes:
#
#   sudo pkill -f '^/usr/local/bin/load run'
#
# Without the ^ this would also hit runuser, which waits for it: runuser then
# kills it after 2 seconds, and there is no result.
set -euo pipefail

if [ "${1:-}" != --service ]; then
  if systemctl is-active --quiet load-test; then
    echo "A test runs already. This only shows its lines."
    exec sudo journalctl --follow --output=cat --unit=load-test --since=-1min
  fi
  # Without OOMPolicy, the end of a program that needs too much memory would end
  # this script too, and nobody would start it again.
  sudo systemd-run --quiet --collect --unit=load-test --property=OOMPolicy=continue --property=EnvironmentFile=/opt/load-test/secrets/load.env \
    --property=EnvironmentFile=/opt/load-test/upload.env bash "$0" --service "$@"
  echo "The test runs. This only shows its lines: Ctrl-C does not end it. live.sh in a second window shows the numbers."
  exec sudo journalctl --follow --output=cat --unit=load-test --since=-5s
fi
shift

cd /var/lib/load
as_load() { runuser --user load -- /usr/local/bin/load "$@"; }

# Nobody has tried this fleet on AWS before: first-look.sh must have been content.
if ! grep -qsx PASS first/verdict; then
  echo "first-look.sh has not passed here, so the plan does not start." >&2
  exit 1
fi

# The load ends an hour before the machines are deleted, whatever the plan says.
expires=$(jq -r '.expires_at // empty' /opt/load-test/fleet.json 2>/dev/null) || expires=
if [ -z "$expires" ]; then
  echo "/opt/load-test/fleet.json does not say when the machines are deleted, so nobody could say when the load must end." >&2
  exit 1
fi
# The load tool keeps an hour for all after the load. If more is reserved, it gets
# an earlier time.
expires=$(jq -er --arg at "$expires" '($at | fromdate) + 3600 - .approval.guaranteed_cleanup_reserve_seconds | todate' budget.json)

# There may have been a test before this one, which export.sh has saved. An empty
# export.json makes down.sh refuse again until this test is saved too, and the
# timer runs again.
: >export.json
: >export.start # its time: a run that is newer belongs to this test
aws s3 cp --only-show-errors export.json "${UPLOAD_TO:?}/export.json"
systemctl start load-upload.timer load-monitor
run() { as_load run -config run.json -expires "$expires" "$@"; }
# crashed <exit code>: 1 is how it ends in order, also when the run was not good.
# A panic is 2, and a signal 128 and more. A run with a result is over.
crashed() {
  [ "$1" = 2 ] || [ "$1" -ge 128 ] || return 1
  folder=$(find runs -name manifest.json -newer export.start 2>/dev/null | sort | tail -1)
  folder=${folder%/manifest.json}
  [ -n "$folder" ] && [ ! -e "$folder/result.json" ]
}
result=0
run "$@" || result=$?
for again in 1 2; do
  crashed "$result" || break
  # At once: a minute after its last word the workers stop by themselves.
  echo "== THE LOAD TOOL HAS CRASHED ($result). It goes on with $folder: time $again of 2."
  result=0
  run -resume "$folder" "$@" || result=$?
done
systemctl stop load-monitor # waits until it has the last lines
# If the run never began, there is no report either. Its own result counts.
as_load report -monitor monitor -close . || [ "$result" != 0 ] || result=1
if [ -n "$(find runs -name manifest.json -newer export.start 2>/dev/null)" ]; then
  echo "== The test has ended. The next step is export.sh, on your computer."
else
  echo "== THE LOAD NEVER BEGAN: the lines above say why. Repeat the same command. If that does not help: README, \"If something is wrong\"."
fi
exit "$result"
