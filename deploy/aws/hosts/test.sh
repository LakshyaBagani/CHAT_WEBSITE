#!/usr/bin/env bash
# The test itself. Run it on the control host when ready.sh is content.
#
#   test.sh                     the plan that belongs to the profile of the fleet
#   test.sh -skew -reconnect    with optional parts: "load run -h" lists them
#
# It watches all machines, runs the plan, fetches the last log lines and writes
# the report. It is a service of the system, so it goes on if the connection to
# this host breaks. To end it early, but in order, which takes some minutes:
#
#   sudo pkill -f '^/usr/local/bin/load run'
#
# Without the ^ this would also hit runuser, which waits for it: runuser then
# kills it after 2 seconds, and there is no result.
set -euo pipefail

if [ "${1:-}" != --service ]; then
  sudo systemd-run --quiet --collect --unit=load-test --property=EnvironmentFile=/opt/load-test/secrets/load.env \
    --property=EnvironmentFile=/opt/load-test/upload.env bash "$0" --service "$@"
  echo "The test runs. This only shows its lines: Ctrl-C does not end it."
  exec sudo journalctl --follow --output=cat --unit=load-test --since=-5s
fi
shift

cd /var/lib/load
as_load() { runuser --user load -- /usr/local/bin/load "$@"; }

# There may have been a test before this one, which export.sh has saved. An empty
# export.json makes down.sh refuse again until this test is saved too, and the
# timer runs again.
: >export.json
aws s3 cp --only-show-errors export.json "${UPLOAD_TO:?}/export.json"
systemctl start load-upload.timer load-monitor
result=0
as_load run -config run.json "$@" || result=$?
systemctl stop load-monitor # waits until it has the last lines
# If the run never began, there is no report either. Its own result counts.
as_load report -monitor monitor -close . || [ "$result" != 0 ] || result=1
echo "== The test has ended. The next step is export.sh, on your computer."
exit "$result"
