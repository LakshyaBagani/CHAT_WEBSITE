#!/usr/bin/env bash
# The only thing that the control host can make this machine do, through the two
# documents of stack/repair.tf:
#
#   repair.sh diagnose <program> <token>    how it is: changes nothing
#   repair.sh restart <program> <token>     starts its container again, with the
#                                           same image, settings and disks
#
# The programs are those in repair.services, which boot.sh has written: never a
# database that AWS runs, for there is no container of it here. A token does
# something only once. It is on the disk before anything happens, and whoever
# comes with it again gets the first answer.
#
# The exit code: 0 done, 1 not done, 2 refused, 3 nobody knows how the first try
# has ended, 4 another order still runs.
set -euo pipefail
export LC_ALL=C
umask 077

refuse() {
  echo "refused: $*"
  exit 2
}
[ $# = 3 ] || refuse "an order has three words"
order=$1 program=$2 token=$3
case $order in diagnose | restart) ;; *) refuse "the order is not diagnose or restart" ;; esac
[[ $token =~ ^[a-z0-9-]{8,64}$ ]] || refuse "the token has another form"
[[ $program =~ ^[a-z]{1,20}$ ]] || refuse "this is no name of a program"
grep -qxF -- "$program" /opt/load-test/repair.services || refuse "this machine has no such program"

# ---- What the orders do ----

state() {
  timeout 15 docker inspect --type container --format \
    'status={{.State.Status}} exit={{.State.ExitCode}} out-of-memory={{.State.OOMKilled}} restarts={{.RestartCount}} started={{.State.StartedAt}} ended={{.State.FinishedAt}} image={{.Config.Image}}' "$program"
}

diagnose() {
  local now
  now=$(state) || return 1
  echo "container: $now"
  echo "it uses: $(timeout 15 docker stats --no-stream --format 'cpu={{.CPUPerc}} memory={{.MemUsage}}' "$program")"
  echo "disks:"
  df -Ph -x tmpfs -x devtmpfs -x overlay
  echo "memory in MB:"
  free -m
  echo "its last lines:"
  timeout 20 docker logs --tail 50 "$program" 2>&1
}

restart() {
  local seconds=30 now
  # These write what they have in memory to the disk before they end.
  case $program in cassandra | kafka) seconds=120 ;; esac
  now=$(state) || return 1
  echo "before: $now"
  timeout $((seconds + 60)) docker restart -t "$seconds" "$program" >/dev/null || return 1
  sleep 5
  now=$(state) || return 1
  echo "after: $now"
  [[ $now = "status=running "* ]]
}

carry_out() {
  case $order in
    diagnose) diagnose ;;
    restart) restart ;;
  esac
}

# ---- Once for each token ----

kept=/var/lib/load-test-repair
seen=$kept/$token
mkdir -p "$kept"
exec 9>"$kept/lock"
flock -w 60 9 || {
  echo "another order still runs"
  exit 4
}
if [ -d "$seen" ]; then
  [ ! -s "$seen/order" ] || [ "$(cat "$seen/order")" = "$order $program" ] || refuse "the token belongs to another order"
  if [ ! -s "$seen/code" ]; then
    echo "this order was begun before, and nobody knows how it has ended"
    exit 3
  fi
  cat "$seen/answer"
  exit "$(cat "$seen/code")"
fi
mkdir "$seen"
echo "$order $program" >"$seen/order"
sync "$seen/order" "$seen" "$kept"

# Without the cleaner there is no answer: nothing leaves this machine as it is.
code=0
carry_out 2>&1 | python3 -I /opt/load-test/hosts/clean.py /opt/load-test/secrets/*.env >"$seen/answer" || code=1
echo "$code" >"$seen/code"
sync "$seen/answer" "$seen/code" "$seen"
cat "$seen/answer"
exit "$code"
