#!/usr/bin/env bash
# Creates the databases and machines of the run that arm.sh prepared. From here
# on it costs money.
#
#   up.sh --profile <bk300|bk200> --approve-spend
#
# Both are for the same load, 200,000 users and 10,000 messages a second, in the one zone
# that PLACEMENT_ZONE and PLACEMENT_ZONE_ID in settings.env name. bk300 has 300 vCPUs:
# that is the most for a run, with the workers and the control host, and nothing here
# raises it. bk200 has 200. Their sizes are in stack/fleet.tf, and no option changes them.
#
# It refuses if anything that limits the cost is missing: --approve-spend, the
# owner's approval in settings.env, the right account, prices of the last 13 days
# (the load tool counts the money too, and refuses older ones than 14), an end within the
# approved time, a dead-man switch that works and is set for this run. It also refuses if
# this run, until all of it is deleted, and all runs before it with the same profile
# would cost more than what is approved without the reserve for the cleanup, and if the
# approval is above ceiling_usd in prices.json.
#
# It needs the four QUALIFIED_* values in settings.env. There is no second choice: if AWS
# cannot say that everything fits, nothing is made, and if a machine or a database is not
# in the zone afterwards, all of it is deleted at once.
#
# It may be repeated for the same run, to continue after an error.
set -euo pipefail

profile='' approved=no
while [ $# -gt 0 ]; do
  case $1 in
    --profile) profile=${2:-} && shift 2 ;;
    --approve-spend) approved=yes && shift ;;
    *) echo "unknown option $1" >&2 && exit 2 ;;
  esac
done
if [ "$approved" != yes ]; then
  echo "This costs money: cost.sh shows how much. Say --approve-spend if it is approved." >&2
  exit 1
fi
. "$(dirname "$0")/session.sh"

most=300 # vCPUs of a run, as the owner has set it
jq -e --arg profile "$profile" '.hours | has($profile)' "$here/prices.json" >/dev/null || die "--profile must be bk300 or bk200."
days=13
jq -e --argjson days "$days" '.checked | strptime("%Y-%m-%d") | mktime | now - . | . > -86400 and . <= $days * 86400' "$here/prices.json" >/dev/null ||
  die "The date of the prices is not within the last $days days. Compare them with the lists named in prices.json and set the new date."

read_approval "$(planned_seconds)"
zone=null zone_id=null standby=null
read_placement
ceiling=$(jq --arg profile "$profile" '.[$profile].ceiling_usd' "$here/prices.json")
jq -e --argjson most "$ceiling" '.approved_max_cost_usd <= $most' <<<"$approval" >/dev/null ||
  die "APPROVED_MAX_COST_USD is more than $ceiling USD, the most that a run of $profile may ever cost. No script raises that."
allowed=$(jq .approved_max_runtime_seconds <<<"$approval")
caps=null keep_history=${KEEP_HISTORY:-false} lanes=${CHAT_LANES:-true} threads=${CHAT_THREADS:-null}
read_caps
case $keep_history in true | false) ;; *) die "KEEP_HISTORY must be true or false." ;; esac
case $lanes in true | false) ;; *) die "CHAT_LANES must be true or false." ;; esac
[[ $threads =~ ^([1-4]|null)$ ]] || die "CHAT_THREADS must be 1 to 4, or empty."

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
for file in images.env app.tar.gz bookie.tar.gz kafka.tar.gz media.tar.gz control.tar.gz bin/load bin/e2e bin/docker-compose bin/jmx-exporter.jar; do
  grep -qx "images/$file" "$notes/images-there" || die "$file is not in the bucket. Run images.sh."
done

# From its start, if this is not the first call for this run, until everything is
# deleted. .run/runs has a file for each run that has cost money, also if it
# stopped halfway.
run=$notes/runs/$run_id.json
started=$(jq -n now) repeated=no
[ ! -f "$run" ] || { started=$(jq .started "$run") && repeated=yes; }
before=0 spent=0 # by all earlier runs, and by those with this profile
for file in "$notes"/runs/*.json; do
  [ -f "$file" ] && [ "$file" != "$run" ] || continue
  usd=$(cost_of "$file")
  before=$(jq -n --argjson a "$before" --argjson b "$usd" '$a + $b')
  [ "$(jq -r .profile "$file")" != "$profile" ] || spent=$(jq -n --argjson a "$spent" --argjson b "$usd" '$a + $b')
done

jq -n --arg account "$ACCOUNT_ID" --arg region "$region" --arg run "$run_id" --arg at "$expires_at" --arg bucket "$bucket" \
  --arg cidr "$OPERATOR_CIDR" --arg key "$(cat "$SSH_PUBLIC_KEY_FILE")" --arg profile "$profile" \
  --arg boundary "${PERMISSIONS_BOUNDARY:-}" --argjson started "$started" --argjson spent "$spent" --argjson approval "$approval" \
  --argjson caps "$caps" --argjson keep_history "$keep_history" --argjson lanes "$lanes" --argjson threads "$threads" \
  --argjson zone "$zone" --argjson zone_id "$zone_id" --argjson standby "$standby" '{
    account_id: $account, region: $region, run_id: $run, expires_at: $at, artifact_bucket: $bucket,
    operator_cidr: $cidr, ssh_public_key: $key, profile: $profile,
    began: ($started | floor | todate), spent: $spent, approval: $approval,
    caps: $caps, keep_history: $keep_history, chat_lanes: $lanes, chat_threads: $threads,
    zone: $zone, zone_id: $zone_id, standby_zone: $standby,
    permissions_boundary: (if $boundary == "" then null else $boundary end)
  }' >"$here/stack/run.auto.tfvars.json"
stack init -input=false >/dev/null
stack plan -input=false -out="$notes/plan" >"$notes/plan.txt"
stack show -json "$notes/plan" >"$notes/plan.json"
planned() { jq -r "$@" "$notes/plan.json"; }
planned .planned_values.outputs.bill.value >"$notes/bill.json"

# ---- Would AWS let us? These questions are free. ----

# Only a clear no ends this. An answer that is missing, refused or in another form
# says nothing about the run: it is shown again before the last question. But there is no
# way out if the machines do not fit into the zone, so no answer about that is a no.
doubts=''
doubt() { doubts="$doubts  - $1"$'\n'; }
[ "$lanes" = true ] || doubt "CHAT_LANES is false. Everything that was measured had it on, so nobody knows what this fleet can do without it."
unsure() { die "$1 $profile does not start without knowing it."; }
number() { [[ $1 =~ ^[0-9]+(\.[0-9]+)?$ ]]; }

vcpus=$(planned .planned_values.outputs.vcpus.value)
# Terraform has refused more already. This counts once more, before anybody asks AWS.
if ! number "$vcpus" || ! jq -en --argjson need "$vcpus" --argjson most "$most" '$need <= $most' >/dev/null; then
  die "This would have ${vcpus:-unknown} vCPUs. The most for a run is $most, and nothing raises it."
fi
quota=$(aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --query Quota.Value) || quota=
if ! number "$quota"; then
  unsure "AWS does not say how many vCPUs the account may use. This needs $vcpus: quota L-1216C47A in the console."
elif ! jq -en --argjson need "$vcpus" --argjson have "$quota" '$need <= $have' >/dev/null; then
  die "This needs $vcpus vCPUs, and the account may use $quota.$([ "$profile" != bk300 ] || echo " bk200 is the same load on 200.")"
else
  # Those of other machines are not free: an old run, first-machines.sh, or somebody
  # else. Machines that still switch off count too. Those of this run are in $vcpus.
  others=$(aws ec2 describe-instances --filters Name=instance-state-name,Values=pending,running,stopping,shutting-down \
    --query "Reservations[].Instances[].{type: InstanceType, spot: InstanceLifecycle, cores: CpuOptions.CoreCount, threads: CpuOptions.ThreadsPerCore, run: Tags[?Key=='run_id'] | [0].Value}") || others=
  others=$(jq -e --arg run "$run_id" 'map(select((.type | test("^[acdhimrtz]")) and .spot == null and .run != $run) | .cores * .threads) | add // 0' <<<"$others") || others=
  if ! number "$others"; then
    unsure "AWS does not say how many vCPUs other machines use now. This needs $vcpus of $quota."
  elif ! jq -en --argjson need "$vcpus" --argjson have "$quota" --argjson others "$others" '$need + $others <= $have' >/dev/null; then
    die "This needs $vcpus vCPUs. Other machines of the account use $others of its $quota. Delete them first: leftovers.sh shows those of the load test."
  fi
fi
planned .planned_values.outputs.inventory.value >"$notes/inventory.json"
here_only=(--account "$ACCOUNT_ID" --zone "$PLACEMENT_ZONE" --zone-id "$PLACEMENT_ZONE_ID")
python3 "$here/placement.py" planned "$notes/inventory.json" --profile "$profile" "${here_only[@]}" --free "$(jq -n "$quota - $others")" ||
  die "The machines would not all be in $PLACEMENT_ZONE_ID. Nothing was made."
known=$(aws ec2 describe-availability-zones --zone-names "$PLACEMENT_ZONE" --query 'AvailabilityZones[0].[ZoneId,State]' --output text) || known=
[ "$known" = "$PLACEMENT_ZONE_ID"$'\t'available ] ||
  die "AWS does not say that $PLACEMENT_ZONE is $PLACEMENT_ZONE_ID and available, but: ${known:-nothing}. Nothing was made."

# New accounts can have less than the usual 50 TiB.
gb=$(jq '."disk/gp3-gb" + ."logs/gp3-gb"' "$notes/bill.json")
disks=(--service-code ebs --quota-code L-7A658B76 --query Quota.Value)
quota=$(aws service-quotas get-service-quota "${disks[@]}" 2>/dev/null) ||
  quota=$(aws service-quotas get-aws-default-service-quota "${disks[@]}") || quota=
if ! number "$quota"; then
  doubt "AWS does not say how many TiB of gp3 disks the account may use. This needs $gb GB: quota L-7A658B76 in the console."
elif ! jq -en --argjson need "$gb" --argjson have "$quota" '$need <= $have * 1024' >/dev/null; then
  die "This needs $gb GB of gp3 disks, and the account may use $quota TiB: quota L-7A658B76 of the service ebs. Nothing was made."
fi

zone=$PLACEMENT_ZONE
offered=$(aws ec2 describe-instance-type-offerings --location-type availability-zone --filters "Name=location,Values=$zone" \
  --query 'InstanceTypeOfferings[].InstanceType' --output text) || offered=
if [[ $offered != *.* ]]; then
  unsure "AWS does not say which machines $zone has. first-machines.sh tries them."
else
  for type in $(planned '[.planned_values.root_module.resources[] | select(.type == "aws_instance") | .values.instance_type] | unique[]'); do
    grep -qwF "$type" <<<"$offered" || die "$zone has no $type."
  done
fi

of_plan() { planned ".planned_values.root_module.resources[] | select(.address == \"$1\") | .values.$2"; }
version=$(of_plan aws_db_instance.postgres engine_version)
class=$(of_plan aws_db_instance.postgres instance_class)
offers=$(aws rds describe-orderable-db-instance-options --engine postgres --engine-version "$version" --db-instance-class "$class" \
  --query "length(OrderableDBInstanceOptions[?StorageType=='gp3' && contains(AvailabilityZones[].Name, '$zone')])") || offers=
if ! number "$offers"; then
  unsure "RDS does not say whether it has PostgreSQL $version on $class in $zone."
elif [ "$offers" = 0 ]; then
  die "RDS does not offer PostgreSQL $version on $class in $zone. See postgres_version in stack/variables.tf."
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
jq -en --argjson left "$left" --arg profile "$profile" --slurpfile prices "$here/prices.json" '$left >= ($prices[0].hours[$profile] - 0.25) * 3600' >/dev/null ||
  doubt "The run ends at $expires_at, which is too early for the whole plan of $profile. Use arm.sh --hours $(jq --arg profile "$profile" '.hours[$profile]' "$here/prices.json")."

# ---- What it costs ----

python3 "$here/traffic.py" --zone-id "$PLACEMENT_ZONE_ID" >"$notes/traffic.md" ||
  die "Write these prices into traffic.json, with the page where they are. Nothing was made."
echo "The run $run_id will make:"
planned '[.resource_changes[] | select(.change.actions | index("create"))] | group_by(.type)[] | "  \(length) x \(.[0].type)"'
echo "The messages are in BookKeeper, and go away when all devices have them or after 30 days$([ "$keep_history" = false ] || echo ". KEEP_HISTORY: all stay for 30 days")."
echo "$vcpus vCPUs, of at most $most, with the workers and the control host. PostgreSQL and Valkey are services of AWS and not in this number."
echo "These machines:"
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
jq -r --argjson sum "$(jq -n "$spent + $now")" 'if $sum > .soft_budget_usd then "Note: this is above the planned \(.soft_budget_usd) USD. It ends nothing." else empty end' <<<"$approval"

[ -z "$doubts" ] || printf '\nLOOK AT THIS FIRST:\n%s\n' "$doubts"
printf 'Type the name of the run (%s) to make all this: ' "$run_id"
read -r answer
[ "$answer" = "$run_id" ] || die "Nothing was made."

# ---- Now ----

jq -n --arg run "$run_id" --arg profile "$profile" --arg at "$expires_at" --argjson started "$started" --slurpfile bill "$notes/bill.json" \
  '{ run_id: $run, profile: $profile, expires_at: $at, started: $started, bill: $bill[0] }' >"$run"
# Nothing else can take the place of what is missing or somewhere else, so what is there is
# deleted at once. down.sh asks nothing, and it also works halfway. If
# this was not the first call, a test may be running there, and only a person decides.
give_up() {
  [ "$repeated" = no ] ||
    die "$1 Nothing is deleted, because $run_id was there before this call, and it goes on costing money. Look at it, and if it is of no use: down.sh --force-lose-evidence."
  echo "$1 $profile has no smaller fleet and no other zone: everything is deleted now." >&2
  "$here/down.sh" --force-lose-evidence >&2 || die "NOT EVERYTHING IS DELETED. Run down.sh --force-lose-evidence again now."
  die "Nothing of the run $run_id is left. It has cost something: see .run/runs."
}
stack apply -input=false "$notes/plan" || give_up "Not everything could be made."

# Where is it really? Two answers of EC2 for each machine, and one for each database.
all_there() {
  local ours=(--filters "Name=tag:run_id,Values=$run_id") at
  aws ec2 describe-instances "${ours[@]}" Name=instance-state-name,Values=pending,running >"$notes/instances.json" || return
  aws ec2 describe-subnets "${ours[@]}" >"$notes/subnets.json" || return
  python3 "$here/placement.py" real --profile "$profile" "$notes/inventory.json" "$notes/instances.json" "$notes/subnets.json" "${here_only[@]}" || return
  at=$(aws rds describe-db-instances --db-instance-identifier "$(stack output -raw postgres_id)" --query 'DBInstances[0].[AvailabilityZone,MultiAZ]' --output text) || return
  [ "$at" = "$zone"$'\t'False ] || { echo "PostgreSQL is not alone in $zone: $at" >&2 && return 1; }
  at=$(aws elasticache describe-cache-clusters --query "CacheClusters[?ReplicationGroupId=='$(stack output -raw redis_id)'].PreferredAvailabilityZone" --output text) || return
  [ "$at" = "$zone" ] || { echo "Valkey is not one server in $zone: $at" >&2 && return 1; }
}
# Once more, in case AWS only did not answer.
all_there || { sleep "${PAUSE:-20}" && all_there; } || give_up "AWS does not show everything in $PLACEMENT_ZONE_ID."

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
echo "  ./start.sh               looks first whether everything works, deletes everything if not, and starts the plan"
