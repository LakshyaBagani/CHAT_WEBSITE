#!/usr/bin/env bash
# Creates the databases and machines of the run that arm.sh prepared. From here
# on it costs money.
#
#   up.sh --profile <pilot|core|climb|break250> --approve-spend [-var <name>=<value>]...
#
# With -var single sizes of the profile can be replaced: see stack/variables.tf.
#
# It refuses if anything that limits the cost is missing: the approval, the right
# account, prices of the last 30 days, an end within 6 hours, a dead-man switch
# that works and is set for this run. It also refuses if this run, until all of it
# is deleted, and all runs before it would together cost 45 USD or more, which is
# 90% of the budget of 50. Only LOAD_TEST_BUDGET_USD=<more> raises that, and
# break250 is never made without it.
#
# It may be repeated for the same run, to continue after an error.
set -euo pipefail

profile='' approved=no sizes=()
while [ $# -gt 0 ]; do
  case $1 in
    --profile) profile=${2:-} && shift 2 ;;
    --approve-spend) approved=yes && shift ;;
    -var) sizes+=(-var "${2:?}") && shift 2 ;;
    *) echo "unknown option $1" >&2 && exit 2 ;;
  esac
done
if [ "$approved" != yes ]; then
  echo "This costs money: cost.sh shows how much. Say --approve-spend if it is approved." >&2
  exit 1
fi
. "$(dirname "$0")/session.sh"

budget=${LOAD_TEST_BUDGET_USD:-50}
jq -en --argjson budget "$budget" '$budget > 0' >/dev/null || die "LOAD_TEST_BUDGET_USD must be a number."
if [ "$profile" = break250 ] && jq -en --argjson budget "$budget" '$budget <= 50' >/dev/null; then
  die "break250 is not part of the budget of 50 USD. If its cost is approved, set LOAD_TEST_BUDGET_USD to the new total."
fi
jq -e --arg profile "$profile" '.hours | has($profile)' "$here/prices.json" >/dev/null || die "--profile must be pilot, core, climb or break250."
jq -e '.checked | strptime("%Y-%m-%d") | mktime | now - . | . > -86400 and . <= 30 * 86400' "$here/prices.json" >/dev/null ||
  die "The date of the prices is not within the last 30 days. Compare them with the lists named in prices.json and set the new date."

# ---- The end ----

prepared_run
left=$(jq -n --arg at "$expires_at" '($at | fromdate) - now | floor')
[ "$left" -ge 3600 ] || die "The run $run_id ends at $expires_at, in less than an hour. Set a new end with arm.sh."
[ "$left" -le 21600 ] || die "The run $run_id ends at $expires_at, in more than 6 hours. Set a new end with arm.sh."
guard_is_set || die "The dead-man switch does not work, or not for $run_id until $expires_at. Run arm.sh again."

# ---- What would be made ----

[ -f "$SSH_PUBLIC_KEY_FILE" ] || die "There is no file $SSH_PUBLIC_KEY_FILE."
{ aws s3 ls --recursive "s3://$bucket/images/" || true; } | awk '{ print $4 }' >"$notes/images-there"
for file in images.env app.tar.gz cassandra.tar.gz kafka.tar.gz media.tar.gz control.tar.gz bin/load bin/docker-compose bin/jmx-exporter.jar; do
  grep -qx "images/$file" "$notes/images-there" || die "$file is not in the bucket. Run images.sh."
done

jq -n --arg account "$ACCOUNT_ID" --arg region "$region" --arg run "$run_id" --arg at "$expires_at" --arg bucket "$bucket" \
  --arg cidr "$OPERATOR_CIDR" --arg key "$(cat "$SSH_PUBLIC_KEY_FILE")" --arg profile "$profile" \
  --arg boundary "${PERMISSIONS_BOUNDARY:-}" '{
    account_id: $account, region: $region, run_id: $run, expires_at: $at, artifact_bucket: $bucket,
    operator_cidr: $cidr, ssh_public_key: $key, profile: $profile,
    permissions_boundary: (if $boundary == "" then null else $boundary end)
  }' >"$here/stack/run.auto.tfvars.json"
stack init -input=false >/dev/null
stack plan -input=false -out="$notes/plan" ${sizes[@]+"${sizes[@]}"} >"$notes/plan.txt"
stack show -json "$notes/plan" >"$notes/plan.json"
planned() { jq -r "$@" "$notes/plan.json"; }
planned .planned_values.outputs.bill.value >"$notes/bill.json"

# ---- Would AWS let us? These questions are free. ----

vcpus=$(planned .planned_values.outputs.vcpus.value)
quota=$(aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --query Quota.Value)
jq -en --argjson need "$vcpus" --argjson have "$quota" '$need <= $have' >/dev/null ||
  die "This needs $vcpus vCPUs, and the account may use $quota. Ask for more: README, \"Before the first run\"."

zone=$(planned .variables.zone.value)
offered=$(aws ec2 describe-instance-type-offerings --location-type availability-zone --filters "Name=location,Values=$zone" \
  --query 'InstanceTypeOfferings[].InstanceType' --output text)
for type in $(planned '[.planned_values.root_module.resources[] | select(.type == "aws_instance") | .values.instance_type] | unique[]'); do
  grep -qwF "$type" <<<"$offered" || die "$zone has no $type."
done

of_plan() { planned ".planned_values.root_module.resources[] | select(.address == \"$1\") | .values.$2"; }
version=$(of_plan aws_db_instance.postgres engine_version)
class=$(of_plan aws_db_instance.postgres instance_class)
[ "$(aws rds describe-orderable-db-instance-options --engine postgres --engine-version "$version" --db-instance-class "$class" \
  --query "length(OrderableDBInstanceOptions[?StorageType=='gp3' && MultiAZCapable])")" -ge 1 ] ||
  die "RDS does not offer PostgreSQL $version on $class with a standby."
aws rds describe-engine-default-parameters --db-parameter-group-family postgres18 \
  --query 'EngineDefaults.Parameters[?IsModifiable].[ParameterName]' --output text >"$notes/parameters"
for name in $(of_plan aws_db_parameter_group.postgres 'parameter[].name'); do
  grep -qx "$name" "$notes/parameters" || die "RDS does not let us set $name. See stack/databases.tf."
done
version=$(of_plan aws_elasticache_replication_group.redis engine_version)
[ "$(aws elasticache describe-cache-engine-versions --engine valkey --engine-version "$version" --query 'length(CacheEngineVersions)')" -ge 1 ] ||
  die "ElastiCache does not offer Valkey $version."

# ---- What it costs ----

echo "The run $run_id will make:"
planned '[.resource_changes[] | select(.change.actions | index("create"))] | group_by(.type)[] | "  \(length) x \(.[0].type)"'
echo "with these machines:"
planned '[.planned_values.root_module.resources[] | select(.type == "aws_instance") | .values | { type: .instance_type, name: .tags.role }]
  | group_by([.name, .type])[] | "  \(length) x \(.[0].type) for \(.[0].name)"'
echo

# From its start, if this is not the first call for this run, until everything is
# deleted. .run/runs has a file for each run that has cost money, also if it
# stopped halfway.
run=$notes/runs/$run_id.json
started=$(jq -n now)
[ ! -f "$run" ] || started=$(jq .started "$run")
hours=$(jq -n --argjson started "$started" --arg at "$expires_at" --argjson deleting "$deleting" \
  '((($at | fromdate) - $started) / 36 + $deleting * 100 | ceil) / 100')
"$here/cost.sh" "$profile" --hours "$hours" --bill "$notes/bill.json"
now=$("$here/cost.sh" "$profile" --hours "$hours" --bill "$notes/bill.json" --total)
before=0
for file in "$notes"/runs/*.json; do
  [ -f "$file" ] && [ "$file" != "$run" ] || continue
  before=$(jq -n --argjson a "$before" --argjson b "$(cost_of "$file")" '$a + $b')
done
echo
echo "Earlier runs: $before USD. This one until $expires_at, and $deleting hours to delete it: $now USD. Budget: $budget USD."
# In whole cents, so that 44.99 is allowed and 45.00 is not.
jq -en --argjson before "$before" --argjson now "$now" --argjson budget "$budget" \
  '(($before + $now) * 100 | round) < ($budget * 90 | round)' >/dev/null ||
  die "That is 90% of the budget or more. Set an earlier end with arm.sh, or do not start."

printf 'Type the name of the run (%s) to make all this: ' "$run_id"
read -r answer
[ "$answer" = "$run_id" ] || die "Nothing was made."

# ---- Now ----

jq -n --arg run "$run_id" --arg profile "$profile" --arg at "$expires_at" --argjson started "$started" --slurpfile bill "$notes/bill.json" \
  '{ run_id: $run, profile: $profile, expires_at: $at, started: $started, bill: $bill[0] }' >"$run"
stack apply -input=false "$notes/plan" ||
  die "It stopped halfway, and what is there costs money. Repeat the same command, or run down.sh --force-lose-evidence."

# The switch must see all of it, or it could not delete it.
machines=$(stack output -json fleet | jq '.hosts | length')
report=$(ask_guard list) || report='{}'
jq -e --argjson machines "$machines" '(.found.instances | length) == $machines and (.found.databases | length) == 1 and (.found.caches | length) == 1' <<<"$report" >/dev/null ||
  die "THE DEAD-MAN SWITCH DOES NOT SEE EVERYTHING. Run down.sh --force-lose-evidence now. It sees: $report"

# RDS chooses the zone of a database with a standby. In the other zone every
# query would take longer and its traffic would cost money.
postgres_id=$(stack output -raw postgres_id)
at=$(aws rds describe-db-instances --db-instance-identifier "$postgres_id" --query 'DBInstances[0].AvailabilityZone' --output text)
if [ "$at" != "$zone" ]; then
  echo "PostgreSQL is in $at. It now changes places with its standby in $zone, which takes a minute or two."
  aws rds reboot-db-instance --db-instance-identifier "$postgres_id" --force-failover >/dev/null
fi

# ---- The way in ----

private_key=${SSH_PUBLIC_KEY_FILE%.pub}
[ -f "$private_key" ] || private_key=$SSH_PUBLIC_KEY_FILE # it is in an agent
rm -f "$notes/known_hosts"
{
  stack output -json fleet | jq -r '.hosts[] | select(.name != "control") | "Host \(.name)\n  HostName \(.ip)\n  ProxyJump control"'
  cat <<CONFIG
Host control
  HostName $(stack output -raw control_address)
Host *
  User ec2-user
  IdentityFile "$private_key"
  IdentitiesOnly yes
  ConnectTimeout 10
  ServerAliveInterval 30
  StrictHostKeyChecking accept-new
  UserKnownHostsFile "$notes/known_hosts"
CONFIG
} >"$notes/ssh_config"

echo
echo "Everything is made and is deleted from $expires_at on. The machines need about 8 minutes to start:"
echo "  ssh -F $notes/ssh_config control"
echo "  ready.sh --wait"
