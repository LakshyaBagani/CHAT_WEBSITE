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

for tool in aws terraform jq; do
  command -v "$tool" >/dev/null || die "$tool is not installed."
done
[ -f "$here/settings.env" ] || die "Copy settings.example.env to settings.env and fill it in."
# shellcheck source=settings.example.env
. "$here/settings.env"
for name in AWS_PROFILE ACCOUNT_ID OPERATOR_CIDR SSH_PUBLIC_KEY_FILE; do
  [ -n "${!name:-}" ] || die "$name is empty in settings.env."
done

region=$(jq -r .region "$here/prices.json") # the only one with prices
deleting=$(jq .hours_to_delete "$here/prices.json")
export AWS_PROFILE AWS_REGION=$region AWS_DEFAULT_REGION=$region AWS_DEFAULT_OUTPUT=json AWS_PAGER=
account=$(aws sts get-caller-identity --query Account --output text) || die "The profile $AWS_PROFILE is not logged in."
[ "$account" = "$ACCOUNT_ID" ] || die "The profile $AWS_PROFILE belongs to another account than ACCOUNT_ID in settings.env."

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
  local report
  report=$(ask_guard list) || return 1
  jq -e --arg run "$run_id" --arg at "$expires_at" \
    '.project == "chat-load-test" and .run_id == $run and .expires_at == $at and .errors == []' <<<"$report" >/dev/null || return 1
  [ "$(aws scheduler get-schedule --name chat-load-test-guard --query State --output text)" = ENABLED ]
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

on_control() { ssh -F "$notes/ssh_config" control "$@"; }
