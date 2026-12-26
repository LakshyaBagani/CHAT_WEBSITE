#!/usr/bin/env bash
# Saves everything about the run before down.sh deletes it: the logs, metrics and
# evidence on the control host, and the logs of the databases.
#
#   export.sh [folder]     default: evidence/<run>
#
# It may be repeated, also after down.sh: the bucket keeps its copy for 3 days.
. "$(dirname "$0")/session.sh"
prepared_run
folder=${1:-$here/evidence/$run_id}
source=s3://$bucket/runs/$run_id/evidence
mkdir -p "$folder"

# If one part cannot be saved, the others still are.
missing=''
if on_control true; then
  on_control "sudo systemctl stop load-upload.timer && sudo env UPLOAD_TO=$source bash /opt/load-test/hosts/upload.sh --final" ||
    missing=' the last files of the control host.'
else
  echo "The control host does not answer. This is only what it had copied to the bucket before."
fi
"$here/managed-logs.sh" "$folder/managed" || missing="$missing the logs of the databases."

aws s3 sync --only-show-errors "$source" "$folder"
there=$(aws s3 ls --recursive --summarize "$source/" | awk '/Total Objects:/ { n = $3 } /Total Size:/ { b = $3 } END { print n, b }')
here_too=$(cd "$folder" && find . -type f -not -path './managed/*' -exec wc -c {} + | awk '$2 != "total" { n++; b += $1 } END { print n + 0, b + 0 }')
[ "$there" = "$here_too" ] || die "Not complete: the bucket has $there (files, bytes) and $folder has $here_too. Repeat this."
echo "$there (files, bytes) are in $folder"
[ -z "$missing" ] || die "But these are missing, see above:$missing Repeat this, or go on without them."
[ -s "$folder/export.json" ] || die "But export.json is missing: the load tool has not said that its files are complete. down.sh will refuse."
