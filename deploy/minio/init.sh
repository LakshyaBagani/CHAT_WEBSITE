#!/usr/bin/env bash
# Creates the buckets and the Media service's own login. Safe to run again.
set -euo pipefail

export MC_CONFIG_DIR=/tmp/mc
mc alias set local http://minio:9000 admin "$MINIO_ADMIN_PASSWORD" >/dev/null
mc mb --ignore-existing local/media local/transfer
# A safety net: Media deletes the parts itself.
mc ilm import local/transfer < /init/transfer-lifecycle.json
# Uploads can be continued for 7 days, but the server's default is to drop them
# after 1. Media gives up older ones itself; this is the safety net.
mc admin config set local api stale_uploads_expiry=192h >/dev/null
mc admin policy create local media /init/media-policy.json
mc admin user add local "$S3_ACCESS_KEY" "$S3_SECRET_KEY"
# "attach" fails when it is attached already, so look at the result instead.
mc admin policy attach local media --user "$S3_ACCESS_KEY" >/dev/null 2>&1 || true
case "$(mc admin user info local "$S3_ACCESS_KEY")" in
  *"PolicyName: media"*) echo "buckets and login are ready" ;;
  *) echo "the login has no policy" >&2; exit 1 ;;
esac
