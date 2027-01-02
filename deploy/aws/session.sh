# shellcheck shell=bash
# What the scripts for the operator share: the settings, a check that this is the
# right account, and the run that is prepared. It is read with ".", not started.
set -euo pipefail
umask 077

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
notes=$here/.run # what the scripts remember; git ignores it
mkdir -p "$notes/runs"

die() {
  printf '%s\n' "$*" >&2
  exit 1
}

# A Mac that falls asleep breaks a long apply in the middle. This ends with the script.
if command -v caffeinate >/dev/null; then caffeinate -i -w $$ >/dev/null 2>&1 & fi

for tool in aws terraform jq ssh curl; do
  command -v "$tool" >/dev/null || die "$tool is not installed."
done
[ -f "$here/settings.env" ] || die "Copy settings.example.env to settings.env and fill it in."
unset AWS_PROFILE AWS_KEYS_FILE # only the settings say which account it is
# shellcheck source=settings.example.env
. "$here/settings.env"
for name in ACCOUNT_ID OPERATOR_CIDR SSH_PUBLIC_KEY_FILE; do
  [ -n "${!name:-}" ] || die "$name is empty in settings.env."
done

# Who the scripts are: a profile, or a file with keys. The file is read as text and
# never run.
key_of() { sed -n "s/^[[:space:]]*$1=//p" "$AWS_KEYS_FILE" | head -n 1 | tr -d '[:space:]'; }
if [ -n "${AWS_KEYS_FILE:-}" ]; then
  [ -z "${AWS_PROFILE:-}" ] || die "settings.env has both AWS_PROFILE and AWS_KEYS_FILE. Leave one of them empty."
  [ -f "$AWS_KEYS_FILE" ] || die "AWS_KEYS_FILE in settings.env: there is no file $AWS_KEYS_FILE."
  AWS_ACCESS_KEY_ID=$(key_of AWS_ACCESS_KEY_ID) AWS_SECRET_ACCESS_KEY=$(key_of AWS_SECRET_ACCESS_KEY)
  [ -n "$AWS_ACCESS_KEY_ID" ] && [ -n "$AWS_SECRET_ACCESS_KEY" ] || die "$AWS_KEYS_FILE has no AWS_ACCESS_KEY_ID= or no AWS_SECRET_ACCESS_KEY=."
  unset AWS_PROFILE AWS_SESSION_TOKEN
  export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
  identity="The key in $AWS_KEYS_FILE"
else
  [ -n "${AWS_PROFILE:-}" ] || die "AWS_PROFILE and AWS_KEYS_FILE are both empty in settings.env."
  export AWS_PROFILE
  identity="The profile $AWS_PROFILE"
fi

region=$(jq -r .region "$here/prices.json") # the only one with prices
deleting=$(jq .hours_to_delete "$here/prices.json")
export AWS_REGION=$region AWS_DEFAULT_REGION=$region AWS_DEFAULT_OUTPUT=json AWS_PAGER=
account=$(aws sts get-caller-identity --query Account --output text) || die "$identity is not accepted by AWS."
[ "$account" = "$ACCOUNT_ID" ] || die "$identity belongs to another account than ACCOUNT_ID in settings.env."

# read_approval <seconds> sets approval, or says all that is missing or makes no
# sense for a run that takes so long. test/load/budget checks the same.
read_approval() {
  local wrong
  approval=$(jq --arg cost "${APPROVED_MAX_COST_USD:-}" --arg runtime "${APPROVED_MAX_RUNTIME_SECONDS:-}" --arg reserve "${CLEANUP_COST_RESERVE_USD:-}" --arg profile "${profile:-bk300}" '
    def number($form): if test($form) then tonumber else null end;
    .[$profile].approval + {
      approved_max_cost_usd: ($cost | number("^[0-9]{1,6}([.][0-9]+)?$")),
      approved_max_runtime_seconds: ($runtime | number("^[0-9]{1,6}$")),
      cleanup_cost_reserve_usd: ($reserve | number("^[0-9]{1,6}([.][0-9]+)?$"))
    }' "$here/prices.json")
  wrong=$(jq -r --argjson need "$1" '
    (if (.approved_max_cost_usd // 0) <= 0 then "APPROVED_MAX_COST_USD is missing or not an amount" else empty end),
    (if (.cleanup_cost_reserve_usd // 0) <= 0 then "CLEANUP_COST_RESERVE_USD is missing or not an amount" else empty end),
    (if (.approved_max_cost_usd // 0) > 0 and (.cleanup_cost_reserve_usd // 0) >= .approved_max_cost_usd
      then "CLEANUP_COST_RESERVE_USD leaves nothing of APPROVED_MAX_COST_USD for the run" else empty end),
    (if (.approved_max_runtime_seconds // 0) <= 0 then "APPROVED_MAX_RUNTIME_SECONDS is missing or not a whole number"
      elif .approved_max_runtime_seconds > 86400 then "APPROVED_MAX_RUNTIME_SECONDS is more than a day"
      elif .approved_max_runtime_seconds < $need then "APPROVED_MAX_RUNTIME_SECONDS is \(.approved_max_runtime_seconds), and this needs \($need)" else empty end),
    (if .guaranteed_cleanup_reserve_seconds < 3600 then "guaranteed_cleanup_reserve_seconds in prices.json is less than 3600" else empty end)' <<<"$approval")
  [ -z "$wrong" ] || die "The approval of the owner is not complete, see settings.example.env:
$wrong"
}
# read_caps sets caps: what one server and one worker take, as somebody has measured
# it. There is no default, because a guess would end the run or make it worthless.
# stack/fleet.tf says how much is needed.
# shellcheck disable=SC2034 # up.sh uses them
read_caps() {
  local name wrong=''
  for name in QUALIFIED_SERVER_USERS QUALIFIED_WORKER_USERS QUALIFIED_WORKER_SENDS QUALIFIED_WORKER_CALLS; do
    [[ ${!name:-} =~ ^[1-9][0-9]{0,6}$ ]] || wrong="$wrong $name"
  done
  [ -z "$wrong" ] || die "These are missing in settings.env, or are not whole numbers above 0:$wrong. They come from a measurement, and nobody guesses them."
  caps=$(jq -n --argjson users "$QUALIFIED_SERVER_USERS" --argjson phones "$QUALIFIED_WORKER_USERS" \
    --argjson sends "$QUALIFIED_WORKER_SENDS" --argjson calls "$QUALIFIED_WORKER_CALLS" \
    '{ server_users: $users, worker_users: $phones, worker_sends: $sends, worker_calls: $calls }')
}
# read_placement sets zone, zone_id and standby, in quotes for jq: the only zone in which
# something may run. There is no default and no second one. Of the standby zone only an
# empty subnet is needed, because RDS asks for two.
# shellcheck disable=SC2034 # up.sh uses them
read_placement() {
  [[ ${PLACEMENT_ZONE:-} =~ ^${region}[a-z]$ ]] && [[ ${PLACEMENT_ZONE_ID:-} =~ ^[a-z]{3,4}[0-9]-az[0-9]$ ]] ||
    die "PLACEMENT_ZONE and PLACEMENT_ZONE_ID in settings.env must name one zone of $region, like ${region}a and the id that AWS gives it. Nobody guesses them."
  zone=\"$PLACEMENT_ZONE\" zone_id=\"$PLACEMENT_ZONE_ID\" standby=\"${region}b\"
  [ "$zone" != "$standby" ] || standby=\"${region}a\"
}
# What the plan needs, from arm.sh until everything is deleted.
planned_seconds() { jq --arg profile "${profile:-bk300}" '.[$profile].approval | .nominal_runtime_seconds - 3600 + .guaranteed_cleanup_reserve_seconds' "$here/prices.json"; }

guard() { terraform -chdir="$here/guard" "$@"; }
stack() { terraform -chdir="$here/stack" "$@"; }

# prepared_run sets run_id, expires_at and bucket: what the dead-man switch is
# set for.
# shellcheck disable=SC2034 # the scripts use them
prepared_run() {
  run_id=$(guard output -raw run_id 2>/dev/null) || true
  # Without any state Terraform only warns, so the answer itself must be right.
  [[ $run_id =~ ^r[0-9]{8}$ ]] || die "The dead-man switch is not set. Run arm.sh first."
  expires_at=$(guard output -raw expires_at)
  bucket=$(guard output -raw artifact_bucket)
}

# ask_guard <list|delete> starts the dead-man switch once and prints its report.
ask_guard() {
  local answer=$notes/guard.json status
  status=$(aws lambda invoke --function-name chat-load-test-guard --cli-read-timeout 300 \
    --cli-binary-format raw-in-base64-out --payload "{\"mode\":\"$1\"}" "$answer") || return 1
  if ! jq -e '.FunctionError == null' <<<"$status" >/dev/null; then
    cat "$answer" >&2
    return 1
  fi
  cat "$answer"
}

# guard_is_set says no if the switch is not set for exactly this run, or cannot
# look at everything.
guard_is_set() {
  local report clock
  report=$(ask_guard list) || return 1
  jq -e --arg run "$run_id" --arg at "$expires_at" \
    '.project == "chat-load-test" and .run_id == $run and .expires_at == $at and .errors == []' <<<"$report" >/dev/null || return 1
  # Its description names the run. If arm.sh stopped in the middle, the function
  # can be new and the clock still that of the time before.
  clock=$(aws scheduler get-schedule --name chat-load-test-guard --query '[State,Description]' --output text) || return 1
  [[ $clock = ENABLED*" run $run_id on"* ]]
}

# cost_of <file in .run/runs> is what a run has cost. If down.sh has not noted its
# end, it went on until the switch had deleted everything. It comes from
# prices.json; the bill of AWS arrives a day later.
cost_of() {
  local hours
  hours=$(jq --argjson deleting "$deleting" '((.ended // ((.expires_at | fromdate) + $deleting * 3600)) - .started) / 3600' "$1")
  jq .bill "$1" >"$notes/bill-of-run.json"
  "$here/cost.sh" "$(jq -r .profile "$1")" --hours "$hours" --bill "$notes/bill-of-run.json" --total
}

# How much evidence of the prepared run there is, as "<files> <bytes>". "aws s3
# ls" ends with 1 if there is nothing; then both are 0. Other errors are errors.
in_bucket() {
  { aws s3 ls --recursive --summarize "s3://$bucket/runs/$run_id/evidence/" || [ $? = 1 ]; } |
    awk '/Total Objects:/ { n = $3 } /Total Size:/ { b = $3 } END { print n + 0, b + 0 }'
}
in_folder() { # <folder>, without what was made on this computer
  { cd "$1" 2>/dev/null && find . -type f -not -path './managed/*' -not -path './runs/*/charts/*' -not -name .DS_Store -exec wc -c {} + || true; } |
    awk '$2 != "total" { n++; b += $1 } END { print n + 0, b + 0 }'
}

on_control() { ssh -F "$notes/ssh_config" control "$@"; }
