#!/usr/bin/env bash
# Starts one machine of each type for a moment, a day or more before the run. At
# the first machine in a region AWS may answer "PendingVerification" and look at a
# new account for minutes, sometimes hours. That must not happen when the
# databases already cost money. It also shows whether the zone has each type.
#
#   first-machines.sh --approve-spend [zone]     default: the one of the test
#
# All together cost about 0.05 USD and need 44 vCPUs of the quota. They are
# deleted at once, also if this is stopped in the middle. The dead-man switch does
# not know them, so each also switches itself off after its start, which deletes
# it. leftovers.sh and arm.sh would find one that is left. They use the default
# network of the account.
. "$(dirname "$0")/session.sh"
[ "${1:-}" = --approve-spend ] || die "This costs about 0.05 USD. Say --approve-spend if it is approved."
zone=${2:-${region}a}

tags='Tags=[{Key=project,Value=chat-load-test},{Key=run_id,Value=first}]'
started=() failed=''
# One that AWS has started but not told us of yet is found by its tags.
clean_up() {
  local found
  trap - EXIT
  trap '' INT TERM HUP # a second Ctrl-C must not stop this
  found=$(aws ec2 describe-instances --filters Name=tag:project,Values=chat-load-test Name=tag:run_id,Values=first \
    Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text) || found=''
  # shellcheck disable=SC2207 # ids have no spaces
  found=($(tr -s ' \t' '\n' <<<"${started[*]-} $found" | sort -u))
  [ ${#found[@]} -gt 0 ] || return 0
  aws ec2 terminate-instances --instance-ids "${found[@]}" >/dev/null
  trap - INT TERM HUP
  aws ec2 wait instance-terminated --instance-ids "${found[@]}"
  echo "They are deleted."
}
trap clean_up EXIT
trap 'exit 130' INT TERM HUP # without it, Ctrl-C would only end the aws command
for type in $(jq -r '[.lines[] | select(.unit == "machine") | .id | split("/")[1]] | unique[]' "$here/prices.json"); do
  if id=$(aws ec2 run-instances --count 1 --instance-type "$type" --placement "AvailabilityZone=$zone" \
    --image-id resolve:ssm:/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 \
    --instance-initiated-shutdown-behavior terminate --user-data $'#!/bin/bash\nsystemctl poweroff\n' \
    --tag-specifications "ResourceType=instance,$tags" "ResourceType=volume,$tags" \
    --query 'Instances[0].InstanceId' --output text); then
    echo "$type starts in $zone"
    started+=("$id")
  else
    failed="$failed $type"
  fi
done
clean_up
[ -z "$failed" ] || die "Not started, see above:$failed
PendingVerification: wait for the mail of AWS and repeat this. InsufficientInstanceCapacity: repeat it later, or try another zone.
VcpuLimitExceeded: the quota is not there yet; these need 22 vCPUs at once. No default VPC or subnet: aws ec2 create-default-vpc --region $region"
