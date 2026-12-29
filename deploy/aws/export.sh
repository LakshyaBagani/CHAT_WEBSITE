#!/usr/bin/env bash
# Saves everything about the run before down.sh deletes it: the logs, metrics and
# evidence on the control host, and the logs of the databases.
#
#   export.sh [folder]     default: evidence/<run>
#
# It may be repeated, also after down.sh: the bucket keeps its copy for 3 days. The
# report comes first, the evidence and the log lines, 10 GB or more, last. For
# those no machine is needed any more, and it says so.
. "$(dirname "$0")/session.sh"
prepared_run
folder=${1:-$here/evidence/$run_id}
source=s3://$bucket/runs/$run_id/evidence
mkdir -p "$folder"

# If one part cannot be saved, the others still are.
missing=''
if on_control true; then
  # If the test still goes on, the copies every 5 minutes must go on too.
  on_control "sudo systemctl stop load-upload.timer; sudo env UPLOAD_TO=$source bash /opt/load-test/hosts/upload.sh --final; result=\$?
    ! systemctl is-active --quiet load-test || sudo systemctl start load-upload.timer; exit \$result" ||
    missing=' the last files of the control host.'
else
  echo "The control host does not answer. This is only what it had copied to the bucket before."
fi
"$here/managed-logs.sh" "$folder/managed" || missing="$missing the logs of the databases."

aws s3 sync --only-show-errors --exclude '*/evidence/*' --exclude 'monitor/logs/*' --exclude prometheus.tar.gz "$source" "$folder"
for report in "$folder"/runs/*/report.md; do
  [ ! -f "$report" ] || echo "The report: $report"
done
there=$(in_bucket)
if [ -z "$missing" ] && [ -s "$folder/export.json" ]; then
  echo "Everything is in the bucket: $there (files, bytes). The machines are not needed any more: run down.sh now, in a second window."
fi
echo "The rest is downloaded, which takes a while. This says when it is done."
aws s3 sync --only-show-errors "$source" "$folder"
here_too=$(in_folder "$folder")
[ "$there" = "$here_too" ] || die "Not complete: the bucket has $there (files, bytes) and $folder has $here_too. Repeat this."
echo "$there (files, bytes) are in $folder"
[ -z "$missing" ] || die "But these are missing, see above:$missing Repeat this, or go on without them."
[ -s "$folder/export.json" ] || die "But export.json is missing: the load tool has not said that its files are complete. down.sh will refuse. If repeating this does not help: down.sh --force-lose-evidence. What is in $folder stays."
