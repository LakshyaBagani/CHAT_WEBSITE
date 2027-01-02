#!/usr/bin/env bash
# Prepares the databases, on the control host: jobs.sh <folder of the run>
#
# Waits until all of them answer, runs each job, and then tells the app servers
# to start. May be run again.
set -euo pipefail
cd /opt/load-test

within=600 # seconds, for each wait and each job
wait_for() {
  local what=$1 end=$((SECONDS + within))
  shift
  until "$@" >/dev/null 2>&1; do
    if [ $SECONDS -ge $end ]; then
      echo "$what: no answer for $within seconds" >&2
      exit 1
    fi
    sleep 2
  done
  echo "$what: is there"
}
# shellcheck disable=SC2016 # the inner shell fills in $1 and $2
open() { timeout 3 bash -c 'exec 3<>"/dev/tcp/$1/$2"' open "$1" "$2"; }
# shellcheck disable=SC2016
zookeeper() { # it answers as soon as the servers have found each other
  timeout 3 bash -c 'exec 3<>"/dev/tcp/$1/2181"; printf srvr >&3; grep -qE "^Mode: (leader|follower)" <&3' srvr "$1"
}
of_role() { jq -r --arg role "$1" '.hosts[] | select(.role == $role) | "\(.name) \(.ip)"' fleet.json; }

wait_for PostgreSQL open "$(jq -r .postgres.host fleet.json)" 5432
wait_for Redis open "$(jq -r .redis.host fleet.json)" 6379
while read -r name ip; do
  wait_for "Kafka on $name" open "$ip" 9092
  wait_for "ZooKeeper on $name" zookeeper "$ip"
done < <(of_role kafka)

# A new cluster of BookKeeper, which keeps the messages. The bookies end and start again
# until there is one.
zookeeper_says() { stack run --rm -T zookeeper-cli "$@" </dev/null; }
# Only an answer that is a list counts. Anything else ends this, and nothing is made.
there=$(zookeeper_says ls / | grep '^\[' | tail -1) || true
case $there in
  "["*bookkeeper*"]") ;;
  "["*"]") zookeeper_says create /bookkeeper "" >/dev/null ;;
  *) echo "ZooKeeper gave no list of what it has: ${there:-nothing}" >&2 && exit 1 ;;
esac
there=$(zookeeper_says ls /bookkeeper | grep '^\[' | tail -1) || true
case $there in
  *ledgers*) echo "BookKeeper: its cluster is there already" ;;
  "[]")
    stack run --rm -T bookkeeper-shell initnewcluster </dev/null
    echo "BookKeeper: made a new cluster"
    ;;
  *) echo "ZooKeeper has something else in /bookkeeper: ${there:-nothing}" >&2 && exit 1 ;;
esac
while read -r name ip; do wait_for "The bookie on $name" open "$ip" 3181; done < <(of_role bookie)

# Each job is tried for some minutes: a database may not take it at once.
for job in postgres-init kafka-init user-migrate group-migrate media-migrate notification-migrate chat-ring-init; do
  end=$((SECONDS + within))
  until stack up --no-log-prefix --force-recreate --exit-code-from "$job" "$job"; do
    if [ $SECONDS -ge $end ]; then
      echo "$job: still fails after $within seconds" >&2
      exit 1
    fi
    sleep 10
  done
  echo "$job: done"
done

# The app servers ask for this every 3 seconds.
date -u +%FT%TZ >databases-are-ready
aws s3 cp --only-show-errors databases-are-ready "$1/state/databases-are-ready"
echo "the app servers start now"
