#!/usr/bin/env bash
# Lists what of the load test is still in the account, of all runs.
#
#   leftovers.sh           everything
#   leftovers.sh --billed  only what is billed by the hour
#
# The exit code is 1 if something is left that is billed by the hour.
. "$(dirname "$0")/session.sh"
project=chat-load-test

# list <title> <aws command>...: what it finds, one line each
list() {
  local title=$1 found
  shift
  found=$(aws "$@" --output text) || die "Could not look for: $title"
  if [ -z "$found" ] || [ "$found" = None ]; then return 1; fi
  echo "$title"
  awk '{ print "  " $0 }' <<<"$found"
}

# there <title> <aws command>...: whether one thing exists
there() {
  local title=$1 answer
  shift
  answer=$(aws "$@" 2>&1 >/dev/null) && return 0
  grep -qE 'NoSuchEntity|ResourceNotFoundException' <<<"$answer" || die "Could not look for: $title. $answer"
  return 1
}

billed=no
ours="Name=tag:project,Values=$project"
if list "Machines" ec2 describe-instances --filters "$ours" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[].Instances[].[InstanceId,InstanceType,State.Name]'; then billed=yes; fi
if list "Disks" ec2 describe-volumes --filters "$ours" \
  --query 'Volumes[].[VolumeId,Size,State]'; then billed=yes; fi
if list "Fixed addresses" ec2 describe-addresses --filters "$ours" \
  --query 'Addresses[].[AllocationId,PublicIp]'; then billed=yes; fi
if list "Endpoints" ec2 describe-vpc-endpoints --filters "$ours" Name=vpc-endpoint-type,Values=Interface \
  --query 'VpcEndpoints[].[VpcEndpointId,ServiceName,State]'; then billed=yes; fi
if list "PostgreSQL" rds describe-db-instances \
  --query "DBInstances[?starts_with(DBInstanceIdentifier, '$project')].[DBInstanceIdentifier,DBInstanceStatus]"; then billed=yes; fi
if list "PostgreSQL snapshots" rds describe-db-snapshots \
  --query "DBSnapshots[?starts_with(DBInstanceIdentifier, '$project')].[DBSnapshotIdentifier,Status]"; then billed=yes; fi
if list "Redis" elasticache describe-replication-groups \
  --query "ReplicationGroups[?starts_with(ReplicationGroupId, '$project')].[ReplicationGroupId,Status]"; then billed=yes; fi
if [ "$billed" = no ]; then echo "Nothing is left that is billed by the hour."; fi

if [ "${1:-}" != --billed ]; then
  # By their names, because a list of all roles or of all tags would show what
  # else is in the account, and needs rights for that.
  machines=$(sed -n 's/^ *machines = \[\(.*\)\]$/\1/p' "$here/stack/security.tf" | tr -d '",')
  for name in guard guard-schedule $machines; do
    if there "Role $project-$name" iam get-role --role-name "$project-$name"; then echo "Role $project-$name (free)"; fi
  done
  if there "Login" iam get-user --user-name "$project-media"; then echo "Login $project-media (free)"; fi
  list "Orders for repairs (free)" ssm list-documents --filters Key=Owner,Values=Self "Key=tag:project,Values=$project" --query 'DocumentIdentifiers[].[Name]' || true
  list "Networks (free)" ec2 describe-vpcs --filters "$ours" --query 'Vpcs[].[VpcId]' || true
  list "Buckets (cents a month; those of the switch go with disarm.sh)" s3api list-buckets --prefix "$project-" --query 'Buckets[].[Name]' || true
  list "Logs of the switch (cents)" logs describe-log-groups --log-group-name-prefix "/aws/lambda/$project" --query 'logGroups[].[logGroupName]' || true
  if there "The switch" lambda get-function --function-name "$project-guard"; then echo "The dead-man switch and its bucket. disarm.sh removes them."; fi
fi
[ "$billed" = no ]
