#!/usr/bin/env bash
# Creates the databases and machines of the run that arm.sh prepared. From here
# on it costs money.
#
#   up.sh --profile <pilot|core|climb|break250|break250x|axes250> --approve-spend [-var <name>=<value>]...
#
# With -var single sizes of the profile can be replaced: see stack/variables.tf.
#
# It refuses if anything that limits the cost is missing: --approve-spend, the
# owner's approval in settings.env, the right account, prices of the last 30 days,
# an end within the approved time, a dead-man switch that works and is set for this
# run. It also refuses if this run, until all of it is deleted, and all runs before
# it with the same profile would cost more than what is approved without the reserve
# for the cleanup.
#
# axes250 may take more than 6 hours, if they are approved. It needs all 200 vCPUs
# of the account, and prices of the last 13 days, because its load tool counts the
# money too and refuses prices older than 14 days. For the other profiles there is
# also a budget for all runs together: they must stay below 90% of 50 USD. Only
# LOAD_TEST_BUDGET_USD=<more> raises that, and break250 and break250x are never made
# without it.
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
if [[ $profile == break250* ]] && jq -en --argjson budget "$budget" '$budget <= 50' >/dev/null; then
  die "$profile is not part of the budget of 50 USD. If its cost is approved, set LOAD_TEST_BUDGET_USD to the new total."
fi
jq -e --arg profile "$profile" '.hours | has($profile)' "$here/prices.json" >/dev/null || die "--profile must be pilot, core, climb, break250, break250x or axes250."
days=30
[ "$profile" != axes250 ] || days=13
jq -e --argjson days "$days" '.checked | strptime("%Y-%m-%d") | mktime | now - . | . > -86400 and . <= $days * 86400' "$here/prices.json" >/dev/null ||
  die "The date of the prices is not within the last $days days. Compare them with the lists named in prices.json and set the new date."

if [ "$profile" = axes250 ]; then
  read_approval "$(planned_seconds)"
else
  read_approval 3600
fi
allowed=$(jq --arg profile "$profile" 'if $profile == "axes250" then .approved_max_runtime_seconds else [.approved_max_runtime_seconds, 21600] | min end' <<<"$approval")

mode=${STORAGE_MODE:-journal}
case $mode in today | split | journal) ;; *) die "STORAGE_MODE must be today, split or journal." ;; esac

# ---- The end ----

prepared_run
left=$(jq -n --arg at "$expires_at" '($at | fromdate) - now | floor')
# A run that is already there can always be repeated: in its last hour, for a new address of the operator.
[ "$left" -ge 3600 ] || [ -f "$notes/runs/$run_id.json" ] || die "The run $run_id ends at $expires_at, in less than an hour. Set a new end with arm.sh."
[ "$left" -le "$allowed" ] || die "The run $run_id ends at $expires_at, in more than $(jq -n "$allowed / 3600") hours. Set a new end with arm.sh."
guard_is_set || die "The dead-man switch does not work, or not for $run_id until $expires_at. Run arm.sh again."

# ---- What would be made ----

[ -f "$SSH_PUBLIC_KEY_FILE" ] || die "There is no file $SSH_PUBLIC_KEY_FILE."
{ aws s3 ls --recursive "s3://$bucket/images/" || true; } | awk '{ print $4 }' >"$notes/images-there"
for file in images.env app.tar.gz cassandra.tar.gz kafka.tar.gz media.tar.gz control.tar.gz bin/load bin/docker-compose bin/jmx-exporter.jar; do
  grep -qx "images/$file" "$notes/images-there" || die "$file is not in the bucket. Run images.sh."
done

# From its start, if this is not the first call for this run, until everything is
# deleted. .run/runs has a file for each run that has cost money, also if it
# stopped halfway.
run=$notes/runs/$run_id.json
started=$(jq -n now)
[ ! -f "$run" ] || started=$(jq .started "$run")
before=0 spent=0 # by all earlier runs, and by those with this profile
for file in "$notes"/runs/*.json; do
  [ -f "$file" ] && [ "$file" != "$run" ] || continue
  usd=$(cost_of "$file")
  before=$(jq -n --argjson a "$before" --argjson b "$usd" '$a + $b')
  [ "$(jq -r .profile "$file")" != "$profile" ] || spent=$(jq -n --argjson a "$spent" --argjson b "$usd" '$a + $b')
done

jq -n --arg account "$ACCOUNT_ID" --arg region "$region" --arg run "$run_id" --arg at "$expires_at" --arg bucket "$bucket" \
  --arg cidr "$OPERATOR_CIDR" --arg key "$(cat "$SSH_PUBLIC_KEY_FILE")" --arg profile "$profile" --arg mode "$mode" \
  --arg boundary "${PERMISSIONS_BOUNDARY:-}" --argjson started "$started" --argjson spent "$spent" --argjson approval "$approval" '{
    account_id: $account, region: $region, run_id: $run, expires_at: $at, artifact_bucket: $bucket,
    operator_cidr: $cidr, ssh_public_key: $key, profile: $profile, storage_mode: $mode,
    began: ($started | floor | todate), spent: $spent, approval: $approval,
    permissions_boundary: (if $boundary == "" then null else $boundary end)
  }' >"$here/stack/run.auto.tfvars.json"
stack init -input=false >/dev/null
stack plan -input=false -out="$notes/plan" ${sizes[@]+"${sizes[@]}"} >"$notes/plan.txt"
stack show -json "$notes/plan" >"$notes/plan.json"
planned() { jq -r "$@" "$notes/plan.json"; }
planned .planned_values.outputs.bill.value >"$notes/bill.json"

# ---- Would AWS let us? These questions are free. ----

# Only a clear no ends this. An answer that is missing, refused or in another form
# says nothing about the run: it is shown again before the last question.
doubts=''
doubt() { doubts="$doubts  - $1"$'\n'; }
number() { [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]; }

vcpus=$(planned .planned_values.outputs.vcpus.value)
quota=$(aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --query Quota.Value) || quota=
if ! number "$quota"; then
  doubt "AWS does not say how many vCPUs the account may use. This needs $vcpus: quota L-1216C47A in the console."
elif ! jq -en --argjson need "$vcpus" --argjson have "$quota" '$need <= $have' >/dev/null; then
  die "This needs $vcpus vCPUs, and the account may use $quota. Ask for more: README, \"Before the first run\"."
else
  # Those of other machines are not free: an old run, first-machines.sh, or somebody
  # else. Machines that still switch off count too. Those of this run are in $vcpus.
  others=$(aws ec2 describe-instances --filters Name=instance-state-name,Values=pending,running,stopping,shutting-down \
    --query "Reservations[].Instances[].{type: InstanceType, spot: InstanceLifecycle, cores: CpuOptions.CoreCount, threads: CpuOptions.ThreadsPerCore, run: Tags[?Key=='run_id'] | [0].Value}") || others=
  others=$(jq -e --arg run "$run_id" 'map(select((.type | test("^[acdhimrtz]")) and .spot == null and .run != $run) | .cores * .threads) | add // 0' <<<"$others") || others=
  if ! number "$others"; then
    doubt "AWS does not say how many vCPUs other machines use now. This needs $vcpus of $quota."
  elif ! jq -en --argjson need "$vcpus" --argjson have "$quota" --argjson others "$others" '$need + $others <= $have' >/dev/null; then
    die "This needs $vcpus vCPUs. Other machines of the account use $others of its $quota. Delete them first: leftovers.sh shows those of the load test."
  fi
fi

# New accounts can have less than the usual 50 TiB.
gb=$(jq '."disk/gp3-gb" + ."logs/gp3-gb"' "$notes/bill.json")
disks=(--service-code ebs --quota-code L-7A658B76 --query Quota.Value)
quota=$(aws service-quotas get-service-quota "${disks[@]}" 2>/dev/null) ||
  quota=$(aws service-quotas get-aws-default-service-quota "${disks[@]}") || quota=
if ! number "$quota"; then
  doubt "AWS does not say how many TiB of gp3 disks the account may use. This needs $gb GB: quota L-7A658B76 in the console."
elif ! jq -en --argjson need "$gb" --argjson have "$quota" '$need <= $have * 1024' >/dev/null; then
  die "This needs $gb GB of gp3 disks, and the account may use $quota TiB. Ask for more: quota L-7A658B76 of the service ebs."
fi

zone=$(planned .variables.zone.value) standby=$(planned .variables.standby_zone.value)
offered=$(aws ec2 describe-instance-type-offerings --location-type availability-zone --filters "Name=location,Values=$zone" \
  --query 'InstanceTypeOfferings[].InstanceType' --output text) || offered=
if [[ $offered != *.* ]]; then
  doubt "AWS does not say which machines $zone has. first-machines.sh tries them."
else
  for type in $(planned '[.planned_values.root_module.resources[] | select(.type == "aws_instance") | .values.instance_type] | unique[]'); do
    grep -qwF "$type" <<<"$offered" || die "$zone has no $type."
  done
fi

of_plan() { planned ".planned_values.root_module.resources[] | select(.address == \"$1\") | .values.$2"; }
version=$(of_plan aws_db_instance.postgres engine_version)
class=$(of_plan aws_db_instance.postgres instance_class)
offers=$(aws rds describe-orderable-db-instance-options --engine postgres --engine-version "$version" --db-instance-class "$class" \
  --query "length(OrderableDBInstanceOptions[?StorageType=='gp3' && MultiAZCapable && contains(AvailabilityZones[].Name, '$zone') && contains(AvailabilityZones[].Name, '$standby')])") || offers=
if ! number "$offers"; then
  doubt "RDS does not say whether it has PostgreSQL $version on $class in $zone and $standby."
elif [ "$offers" = 0 ]; then
  die "RDS does not offer PostgreSQL $version on $class in $zone with a standby in $standby. Others: -var postgres_version=18.6, or -var standby_zone=..."
fi
aws rds describe-engine-default-parameters --db-parameter-group-family postgres18 \
  --query 'EngineDefaults.Parameters[?IsModifiable].[ParameterName]' --output text >"$notes/parameters" || : >"$notes/parameters"
if ! grep -q '^[a-z_][a-z_]*$' "$notes/parameters"; then
  doubt "RDS does not say which settings of PostgreSQL can be changed."
else
  for name in $(of_plan aws_db_parameter_group.postgres 'parameter[].name'); do
    grep -qx "$name" "$notes/parameters" || die "RDS does not let us set $name. See stack/databases.tf."
  done
fi
version=$(of_plan aws_elasticache_replication_group.redis engine_version)
offers=$(aws elasticache describe-cache-engine-versions --engine valkey --engine-version "$version" --query 'length(CacheEngineVersions)') || offers=
if ! number "$offers"; then
  doubt "ElastiCache does not say whether it has Valkey $version."
elif [ "$offers" = 0 ]; then
  die "ElastiCache does not offer Valkey $version."
fi

# ---- Does this computer fit to it? ----

mine=$(curl -fsS --max-time 10 https://checkip.amazonaws.com 2>/dev/null) || mine=
if [ -n "$mine" ] && [[ $OPERATOR_CIDR = */32 ]] && [ "$mine/32" != "$OPERATOR_CIDR" ]; then
  doubt "Your address is $mine, but OPERATOR_CIDR in settings.env is $OPERATOR_CIDR: you could not log in to the control host."
fi
private_key=${SSH_PUBLIC_KEY_FILE%.pub}
if [ ! -f "$private_key" ]; then
  private_key=$SSH_PUBLIC_KEY_FILE # it is in an agent
  ssh-add -L 2>/dev/null | grep -qF "$(cut -d' ' -f2 "$SSH_PUBLIC_KEY_FILE")" ||
    doubt "There is no private key next to $SSH_PUBLIC_KEY_FILE, and no ssh agent has it: you could not log in."
fi
# The machines get their files from this checkout, and the images were made before.
images=$(aws s3 cp --only-show-errors "s3://$bucket/images/images.env" - | sed -n 's/^SERVICES_TAG=//p') || images=
checkout=$("$here/images.sh" versions 2>/dev/null | sed -n 's/^SERVICES_TAG=//p') || checkout=
if [ -n "$images" ] && [ -n "$checkout" ] && [ "$images" != "$checkout" ]; then
  doubt "The images are from version $images, and this checkout is $checkout. If more than documents has changed: images.sh."
fi
jq -en --argjson left "$left" --arg profile "$profile" --slurpfile prices "$here/prices.json" \
  '$left >= (if $profile == "axes250" then 6.5 else $prices[0].hours[$profile] - 0.5 end) * 3600' >/dev/null ||
  doubt "The run ends at $expires_at, which is too early for the whole plan of $profile. For axes250 approve 28800 seconds: its accounts alone need half an hour."

# ---- What it costs ----

echo "The run $run_id will make:"
planned '[.resource_changes[] | select(.change.actions | index("create"))] | group_by(.type)[] | "  \(length) x \(.[0].type)"'
echo "Storage mode of Chat: $mode"
echo "with these machines:"
planned '[.planned_values.root_module.resources[] | select(.type == "aws_instance") | .values | { type: .instance_type, name: .tags.role }]
  | group_by([.name, .type])[] | "  \(length) x \(.[0].type) for \(.[0].name)"'
echo

hours=$(jq -n --argjson started "$started" --arg at "$expires_at" --argjson deleting "$deleting" \
  '((($at | fromdate) - $started) / 36 + $deleting * 100 | ceil) / 100')
"$here/cost.sh" "$profile" --hours "$hours" --bill "$notes/bill.json"
now=$("$here/cost.sh" "$profile" --hours "$hours" --bill "$notes/bill.json" --total)
echo
echo "This run until $expires_at, and $deleting hours to delete it: $now USD. Earlier runs: $before USD, of them $spent with $profile."
jq -r '"Approved: \(.approved_max_cost_usd) USD, with \(.cleanup_cost_reserve_usd) of them only for the cleanup, and \(.approved_max_runtime_seconds / 3600) hours."' <<<"$approval"
jq -en --argjson spent "$spent" --argjson now "$now" --argjson approval "$approval" \
  '(($spent + $now) * 100 | round) <= (($approval.approved_max_cost_usd - $approval.cleanup_cost_reserve_usd) * 100 | round)' >/dev/null ||
  die "That is more than what is approved without the reserve for the cleanup. Approve more in settings.env, set an earlier end with arm.sh, or do not start."
if [ "$profile" = axes250 ]; then
  jq -r --argjson sum "$(jq -n "$spent + $now")" 'if $sum > .soft_budget_usd then "Note: this is above the planned \(.soft_budget_usd) USD. It ends nothing." else empty end' <<<"$approval"
else
  # In whole cents, so that 44.99 is allowed and 45.00 is not.
  jq -en --argjson before "$before" --argjson now "$now" --argjson budget "$budget" \
    '(($before + $now) * 100 | round) < ($budget * 90 | round)' >/dev/null ||
    die "That is 90% of the budget or more: $budget USD. Set an earlier end with arm.sh, or do not start."
fi

[ -z "$doubts" ] || printf '\nLOOK AT THIS FIRST:\n%s\n' "$doubts"
printf 'Type the name of the run (%s) to make all this: ' "$run_id"
read -r answer
[ "$answer" = "$run_id" ] || die "Nothing was made."

# ---- Now ----

jq -n --arg run "$run_id" --arg profile "$profile" --arg at "$expires_at" --argjson started "$started" --slurpfile bill "$notes/bill.json" \
  '{ run_id: $run, profile: $profile, expires_at: $at, started: $started, bill: $bill[0] }' >"$run"
stack apply -input=false "$notes/plan" ||
  die "It stopped halfway, and what is there costs money. Repeat the same command, or run down.sh --force-lose-evidence.
README, \"If something is wrong\", says what the errors PendingVerification and InsufficientInstanceCapacity mean."

# The switch must see all of it, or it could not delete it.
machines=$(stack output -json fleet | jq '.hosts | length')
endpoints=$(jq '."repair/endpoint" // 0' "$notes/bill.json")
report=
for pause in 5 20 60; do
  report=$(ask_guard list) && break
  report=
  sleep "$pause"
done
[ -n "$report" ] || die "The dead-man switch gives no answer. All is made, and the switch still deletes it at $expires_at. Repeat the same command."
jq -e --argjson machines "$machines" --argjson endpoints "$endpoints" '(.found.instances | length) == $machines and (.found.databases | length) == 1 and (.found.caches | length) == 1 and (.found.endpoints | length) == $endpoints' <<<"$report" >/dev/null ||
  die "THE DEAD-MAN SWITCH DOES NOT SEE EVERYTHING. Run down.sh --force-lose-evidence now. It sees: $report"

# RDS chooses the zone of a database with a standby. In the other zone every
# query would take longer and its traffic would cost money.
postgres_id=$(stack output -raw postgres_id)
at=$(aws rds describe-db-instances --db-instance-identifier "$postgres_id" --query 'DBInstances[0].AvailabilityZone' --output text)
if [ "$at" != "$zone" ]; then
  echo "PostgreSQL is in $at. It now changes places with its standby in $zone, which takes a minute or two."
  aws rds reboot-db-instance --db-instance-identifier "$postgres_id" --force-failover >/dev/null ||
    echo "IT DID NOT CHANGE. Repeat up.sh in some minutes, before the test."
fi

# ---- The way in ----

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
echo "  ready.sh --wait          (\"command not found\": the machine still starts, so again in a minute)"
