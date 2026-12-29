#!/usr/bin/env bash
# The last step: removes the dead-man switch, and the bucket with the images and
# all evidence in it. After this, nothing of the load test is in the account.
#
#   disarm.sh                          only if export.sh has saved the last run
#   disarm.sh --force-lose-evidence    in any case
. "$(dirname "$0")/session.sh"
"$here/leftovers.sh" --billed || die "The switch stays until everything else is gone: down.sh"
[ -z "$(stack state list 2>/dev/null)" ] || die "Terraform still knows parts of the last run: down.sh"
if [ "${1:-}" != --force-lose-evidence ] && (prepared_run) 2>/dev/null; then
  prepared_run
  there=$(in_bucket) # alone: with a second one in the line its error would be lost
  here_too=$(in_folder "$here/evidence/$run_id")
  [ "$there" = "0 0" ] || [ "$there" = "$here_too" ] ||
    die "The bucket has $there (files, bytes) of evidence of $run_id, and evidence/$run_id has $here_too. Run export.sh, or disarm.sh --force-lose-evidence."
fi
guard destroy
"$here/leftovers.sh"
