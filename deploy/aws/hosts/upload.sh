#!/usr/bin/env bash
# Copies what is in /var/lib/load to the bucket, which outlives this machine.
# The way there is free.
#
#   upload.sh          the timer does this every 5 minutes. It leaves out files that
#                      somebody has written to in the last 2 minutes, but not the
#                      numbers and logs (.jsonl and .jsonl.zst): these only grow,
#                      from the beginning of a test to its end
#   upload.sh --final  everything, then the data of Prometheus, and last
#                      export.json, with which the load tool says that its files
#                      are complete. If that is in the bucket, everything is.
set -euo pipefail
cd /var/lib/load
: "${UPLOAD_TO:?}"

# The audit sorts the evidence into files of its own, up to 30 GB, and removes them.
skip=(--exclude 'prometheus*' --exclude '*/audit-*' --exclude 'lost+found/*' --exclude export.json)
if [ "${1:-}" != --final ]; then
  while IFS= read -r file; do
    skip+=(--exclude "${file#./}")
  done < <(find . -path ./prometheus -prune -o -type f -mmin -2 ! -name '*.jsonl' ! -name '*.jsonl.zst' -print)
fi
aws s3 sync --only-show-errors . "$UPLOAD_TO" "${skip[@]}"

if [ "${1:-}" = --final ]; then
  # Prometheus writes its last hours into one folder that any other can open.
  rm -rf prometheus/snapshots
  curl -fsS -X POST http://127.0.0.1:9090/api/v1/admin/tsdb/snapshot >/dev/null
  tar -C prometheus/snapshots -czf prometheus.tar.gz .
  rm -rf prometheus/snapshots
  for file in prometheus.tar.gz export.json; do
    [ ! -s "$file" ] || aws s3 cp --only-show-errors "$file" "$UPLOAD_TO/$file"
  done
fi
echo "copied to the bucket: $(du -sh --exclude='prometheus*' . | cut -f1) here"
