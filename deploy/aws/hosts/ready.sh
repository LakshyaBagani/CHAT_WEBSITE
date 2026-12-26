#!/usr/bin/env bash
# Is everything up? Run it on the control host.
#
#   ready.sh         checks once: exit code 0 if all is well
#   ready.sh --wait  repeats until all is well, for at most 15 minutes
#
# The servers of Chat even out their shards by themselves, one shard every 30
# seconds. All is well only when no server is master of two.
set -euo pipefail
fleet=/opt/load-test/fleet.json

answers() { # <code> <url>
  [ "$(curl --silent --max-time 4 --output /dev/null --write-out '%{http_code}' "$2")" = "$1" ]
}
# shellcheck disable=SC2016 # the inner shell fills in $1 and $2
open() { timeout 4 bash -c 'exec 3<>"/dev/tcp/$1/$2"' open "$1" "$2"; }
# shellcheck disable=SC2016
zookeeper() {
  timeout 4 bash -c 'exec 3<>"/dev/tcp/$1/2181"; printf srvr >&3; grep -qE "^Mode: (leader|follower)" <&3' srvr "$1"
}

check_all() {
  local name role ip
  check() { # <what> <command>...: one line in the results, in the background
    local what=$1
    shift
    if "$@" >/dev/null 2>&1; then echo "$name ok $what"; else echo "$name BAD $what"; fi >>"$results" &
  }
  while read -r name role ip; do
    check agent open "$ip" 7071
    case $role in
      app)
        for service in chat:9101 connection:9104 user:9106 group:9107 presence:9108 media:9109 notification:9110 call:9111; do
          check "${service%:*}" answers 200 "http://$ip:${service#*:}/readyz"
        done
        # 401 means that the gateway has User's public keys and checks tokens.
        check gateway answers 401 "http://$ip:8080/v1/me"
        ;;
      cassandra) check cassandra open "$ip" 9042 && check metrics answers 200 "http://$ip:7072/metrics" ;;
      kafka) check kafka open "$ip" 9092 && check zookeeper zookeeper "$ip" && check metrics answers 200 "http://$ip:7072/metrics" ;;
      media) check livekit answers 200 "http://$ip:7880/" && check coturn answers 200 "http://$ip:9641/metrics" ;;
      worker) check worker open "$ip" 7070 ;;
      control) check prometheus answers 200 http://127.0.0.1:9090/-/ready && check grafana answers 200 http://127.0.0.1:3000/api/health ;;
    esac
  done < <(jq -r '.hosts[] | "\(.name) \(.role) \(.ip)"' "$fleet")
  name=databases
  check postgres open "$(jq -r .postgres.host "$fleet")" 5432
  check redis open "$(jq -r .redis.host "$fleet")" 6379
  wait
}

masters() { # one line for each app server: name, shards of which it is the master
  local name ip
  while read -r name ip; do
    echo "$name $(curl --silent --max-time 4 "http://$ip:9101/metrics" |
      sed -n 's/^chat_master{.*shard="\([^"]*\)".*} 1$/\1/p' | paste -sd, -)"
  done < <(jq -r '[.hosts[] | select(.role == "app")] | sort_by(.number)[] | "\(.name) \(.ip)"' "$fleet")
}

what_is_wrong() {
  awk '$2 == "BAD" { printf "  %-14s %s\n", $1, $3 }' "$results" | sort -V
  awk -v shards="$(jq '.shards | length' "$fleet")" '
    { n = split($2, s, ","); all += n; if (n > 1) print "  " $1 " is still master of " $2 }
    END { if (all != shards) print "  " all + 0 " of " shards " shards have a master" }' <<<"$shards"
}

results=$(mktemp)
trap 'rm -f "$results"' EXIT
end=$((SECONDS + 900))
while :; do
  : >"$results"
  check_all
  shards=$(masters)
  wrong=$(what_is_wrong)
  [ -n "$wrong" ] || break
  if [ "${1:-}" != --wait ] || [ $SECONDS -ge $end ]; then
    printf 'Not ready:\n%s\n' "$wrong"
    exit 1
  fi
  echo "$(date -u +%T) still waiting: $(wc -l <<<"$wrong") things are not ready"
  sleep 10
done
echo "All $(wc -l <"$results") parts answer. Masters of the shards:"
awk '{ printf "  %-14s %s\n", $1, ($2 == "" ? "-" : $2) }' <<<"$shards"
echo "Everything is deleted at $(jq -r .expires_at "$fleet"); it is $(date -u +%H:%M) UTC now."
