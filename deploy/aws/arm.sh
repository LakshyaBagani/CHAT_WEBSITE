#!/usr/bin/env bash
# Sets the dead-man switch for a new run. From the given time on it deletes
# everything of the run that is billed by the hour, every 5 minutes, also when
# this computer is off.
#
#   arm.sh --hours <1 to 6, also 2.5>
#
# The time cannot be moved later, because the machines know it too. The bucket
# for images stays the same when this is called again for the next run.
. "$(dirname "$0")/session.sh"

hours=${2:-}
if [ "${1:-}" != --hours ] || ! jq -en --arg h "$hours" '$h | tonumber | . >= 1 and . <= 6' >/dev/null 2>&1; then
  die "After how many hours is everything deleted? arm.sh --hours <1 to 6>"
fi
# The switch watches one run. Setting it for the next one would forget this one.
"$here/leftovers.sh" --billed || die "First delete what is left of the last run: down.sh"
[ -z "$(stack state list 2>/dev/null)" ] || die "Terraform still knows parts of the last run. Run down.sh first."

jq -n --arg account "$ACCOUNT_ID" --arg region "$region" --argjson hours "$hours" \
  --arg boundary "${PERMISSIONS_BOUNDARY:-}" '{
  account_id: $account, region: $region,
  permissions_boundary: (if $boundary == "" then null else $boundary end),
  run_id: (now | strftime("r%m%d%H%M")), expires_at: (now + $hours * 3600 | floor | todate)
}' >"$here/guard/run.auto.tfvars.json"
guard init -input=false >/dev/null
guard apply

prepared_run
for try in 1 2 3 4 5 6 7 8 9 10 11 12; do # new permissions take some seconds
  if guard_is_set; then
    echo "The switch works. From $expires_at on it deletes the run $run_id."
    exit 0
  fi
  echo "The switch does not answer as it should yet ($try of 12)."
  sleep 5
done
die "The switch does not work. up.sh will refuse to start. Its last answer: $(cat "$notes/guard.json")"
