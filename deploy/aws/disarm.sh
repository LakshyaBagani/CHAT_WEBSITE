#!/usr/bin/env bash
# The last step: removes the dead-man switch, and the bucket with the images and
# all evidence in it. After this, nothing of the load test is in the account.
. "$(dirname "$0")/session.sh"
"$here/leftovers.sh" --billed || die "The switch stays until everything else is gone: down.sh"
[ -z "$(stack state list 2>/dev/null)" ] || die "Terraform still knows parts of the last run: down.sh"
guard destroy
"$here/leftovers.sh"
