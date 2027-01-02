#!/usr/bin/env bash
# The test, from the machines that up.sh has made. It looks first whether all
# of it works, with almost no load, and then starts the plan. If a part of the first look
# fails, it deletes everything at once and asks nobody: nothing else may cost money then.
#
#   start.sh
#
# It can be repeated if the connection breaks. Once the plan has started, it deletes
# nothing any more. export.sh and down.sh come after the plan, as always.
. "$(dirname "$0")/session.sh"
prepared_run
[ $# = 0 ] || die "start.sh has no options."
run=$notes/runs/$run_id.json
[ -f "$run" ] && [ -f "$notes/ssh_config" ] || die "up.sh has not made the machines of $run_id."
follow="ssh -F $notes/ssh_config control test.sh"
[ "$(jq -r '.test // empty' "$run")" = "" ] || die "The plan of $run_id was started already. To see it, or to start it again: $follow"

give_up() {
  echo "$1 Everything is deleted now." >&2
  # What was seen goes to the bucket, which stays for 3 days. It may not take long.
  on_control sudo timeout 240 systemctl start load-upload >&2 || echo "The logs could not be saved." >&2
  "$here/down.sh" --force-lose-evidence >&2 || die "NOT EVERYTHING IS DELETED. Run down.sh --force-lose-evidence again now."
  die "Nothing of the run $run_id is left. It has cost something: see .run/runs. What was seen: export.sh."
}
pause=${PAUSE:-20}

echo "1. Is the automatic deletion set for $expires_at?"
for try in 1 2 3; do
  guard_is_set && break
  [ "$try" != 3 ] || give_up "THE DEAD-MAN SWITCH IS NOT SET FOR THIS RUN."
  sleep "$pause"
done
machines=$(stack output -json fleet | jq '.hosts | length') || machines=0
seen=$(ask_guard list | jq '.found.instances | length') || seen=
[ "$machines" -gt 0 ] && [ "$seen" = "$machines" ] || give_up "The dead-man switch sees ${seen:-no} machines, and there are $machines."
echo "   yes, and it sees all $machines machines"

echo "2. The first look: about 20 minutes"
for ((try = 1; ; try++)); do # the control host may still be starting
  on_control test -x /usr/local/bin/first-look.sh && break
  [ "$try" -lt 45 ] || give_up "The control host does not get ready."
  sleep "$pause"
done
for ((try = 1; ; try++)); do
  result=0
  on_control first-look.sh || result=$?
  [ "$result" != 0 ] || break
  # 255 is ssh itself. The look goes on without it, and the next try shows it again.
  [ "$result" = 255 ] && [ "$try" -lt 10 ] || give_up "The first look has failed."
  sleep "$pause"
done

echo "3. The plan"
jq '.test = now' "$run" >"$run.new"
mv "$run.new" "$run"
on_control test.sh || echo "The connection is gone, or the plan did not start. To see it, or to start it: $follow"
