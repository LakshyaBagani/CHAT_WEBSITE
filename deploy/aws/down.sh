#!/usr/bin/env bash
# Deletes the machines, databases and network of the run. The bucket with the
# evidence and the dead-man switch stay; disarm.sh removes them.
#
#   down.sh                          only after export.sh has saved everything
#   down.sh --force-lose-evidence    in any case
. "$(dirname "$0")/session.sh"
prepared_run

case ${1:-} in
  --force-lose-evidence) ;;
  '')
    # It is empty from the beginning of a test until all of it is saved.
    size=$(aws s3api head-object --bucket "$bucket" --key "runs/$run_id/evidence/export.json" \
      --query ContentLength --output text 2>/dev/null) || size=0
    [ "$size" -gt 0 ] ||
      die "The evidence of $run_id is not saved. Run export.sh, or down.sh --force-lose-evidence. Whatever you do, the deletion starts at $expires_at."
    ;;
  *) die "unknown option $1" ;;
esac

# The dead-man switch does the expensive part. So it is tried out at the end of
# every run, and Terraform deletes the rest.
gone=false
if report=$(ask_guard delete); then
  gone=$(jq '[.found.instances, .found.databases, .found.caches] | add == []' <<<"$report")
  jq -r '"The switch deletes: " + ([.deleted | to_entries[] | select(.value != []) | "\(.value | length) \(.key)"] | join(", ") | if . == "" then "nothing" else . end),
    (.errors[] | "  it could not: \(.)")' <<<"$report"
else
  echo "THE SWITCH DOES NOT WORK. Terraform deletes everything now; find out why before the next run."
fi
for try in 1 2 3; do
  [ -n "$(stack state list 2>/dev/null)" ] || break # nothing was made
  stack destroy -input=false -auto-approve && break
  [ "$try" != 3 ] || die "Terraform could not delete everything. leftovers.sh shows what is left."
  sleep 30
done

run=$notes/runs/$run_id.json
if [ -f "$run" ]; then
  # If everything was gone already, the switch did it after the expiry, not now.
  jq --argjson gone "$gone" --argjson deleting "$deleting" \
    '.ended //= (if $gone then [now, (.expires_at | fromdate) + $deleting * 3600] | min else now end)' "$run" >"$run.new"
  mv "$run.new" "$run"
  echo "The run $run_id has cost about $(cost_of "$run") USD with tax. The bill of AWS shows it tomorrow."
fi
"$here/leftovers.sh" --billed
