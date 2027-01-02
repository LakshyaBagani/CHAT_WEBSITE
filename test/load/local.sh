#!/usr/bin/env bash
# Tests the stack that "make up" has started on this machine. All parts of a
# test on AWS take part: two workers, an agent, Prometheus and the monitor.
#   test/load/local.sh pair
#   test/load/local.sh small -break -seed 7
#   test/load/local.sh axes_small
#   test/load/local.sh fixed_small
#   test/load/local.sh axes_small -repair-command "test/load/local.sh repair"
# With the last one, a program that has ended is started again as on AWS, but
# with Docker: this is no test of AWS Systems Manager. The load calls
#   test/load/local.sh repair <diagnose|restart> <program> <token>
# Everything it finds is in .load/<time>-<profile>/.
#
# A laptop shares its processors between the tool and the backend, so the numbers
# say that everything works, not how much the backend can take.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

project=chatapp

# repair does one of two things to one program. It has the same words and the same
# exit codes as deploy/aws/hosts/repair.sh: 0 done, 1 not done, 2 refused, 3 nobody
# knows. Databases and Kafka have only one server here, so they are refused.
repair() {
  refuse() {
    echo "refused: $*"
    exit 2
  }
  [ $# = 3 ] || refuse "an order has three words"
  local order=$1 program=$2 token=$3 container=$project-$2-1 seen=$PWD/.load/repairs/$3 code=0
  [[ $order =~ ^(diagnose|restart)$ ]] || refuse "the order is not diagnose or restart"
  [[ $program =~ ^(chat-[123]|connection-[12]|user|group|presence|media|call|notification|gateway)$ ]] || refuse "$program is not started again here"
  [[ $token =~ ^[a-z0-9-]{8,64}$ ]] || refuse "the token has another form"
  mkdir -p .load/repairs
  if ! mkdir "$seen" 2> /dev/null; then # a token never does anything twice
    [ "$(cat "$seen/order" 2> /dev/null)" = "$order $program" ] || refuse "the token belongs to another order"
    if [ ! -s "$seen/code" ]; then
      echo "this order was begun before, and nobody knows how it has ended"
      exit 3
    fi
    cat "$seen/answer"
    exit "$(cat "$seen/code")"
  fi
  echo "$order $program" > "$seen/order"
  {
    if [ "$order" = restart ]; then docker restart --time 30 "$container" > /dev/null; fi &&
      docker inspect --format 'status={{.State.Status}} exit={{.State.ExitCode}} restarts={{.RestartCount}}' "$container"
  } > "$seen/answer" 2>&1 || code=1
  if [ "$order" = diagnose ]; then docker logs --tail 50 "$container" >> "$seen/answer" 2>&1 || code=1; fi
  echo "$code" > "$seen/code"
  cat "$seen/answer"
  exit "$code"
}
if [ "${1:-}" = repair ]; then
  shift
  repair "$@"
fi

profile=${1:?which profile? pair, small, axes_small or fixed_small}
shift
secrets=${CHAT_ENV:-deploy/.env} # made by "make up"
image=prom/prometheus:v3.17.0    # the same as in deploy/compose.yaml
# Any other sender would send real SMS to the made-up numbers.
sender=$(docker inspect "$project-user-1" --format '{{range .Config.Env}}{{println .}}{{end}}' | sed -n 's/^SMS_SENDER=//p')
if [ "$sender" != dev ]; then
  echo "User sends its codes with \"$sender\". Start it with: SMS_SENDER=dev make up" >&2
  exit 1
fi

out=$PWD/.load/$(date +%m%d-%H%M%S)-$profile
mkdir -p .load/bin "$out"

secret() { sed -n "s/^$1=//p" "$secrets"; }
LOAD_TOKEN=$(openssl rand -hex 32)
LOAD_REDIS_PASSWORD=$(secret REDIS_PASSWORD)
LOAD_POSTGRES_PASSWORD=$(secret POSTGRES_ADMIN_PASSWORD)
export LOAD_TOKEN LOAD_REDIS_PASSWORD LOAD_POSTGRES_PASSWORD

go build -o .load/bin/load ./test/load/cmd/load
CGO_ENABLED=0 GOOS=linux GOARCH=$(docker version --format '{{.Server.Arch}}') go build -o .load/bin/load-linux ./test/load/cmd/load
load=$PWD/.load/bin/load

cat > "$out/run.json" <<JSON
{
  "run_id": "local",
  "profile": "$profile",
  "gateways": ["http://127.0.0.1:18080"],
  "otp": ["http://127.0.0.1:19106"],
  "admin": {
    "redis": [{"addr": "127.0.0.1:16379"}],
    "postgres": [{"addr": "127.0.0.1:15432", "user": "postgres", "name": "postgres"}]
  },
  "workers": [
    {"id": "chat-1", "url": "http://127.0.0.1:17070", "role": "chat"},
    {"id": "media-1", "url": "http://127.0.0.1:17071", "role": "media"}
  ],
  "agents": [{"host": "docker", "role": "all", "cluster": "local", "url": "http://127.0.0.1:17072"}],
  "monitor": "http://127.0.0.1:17073",
  "prometheus": "http://127.0.0.1:17074",
  "calls": {"relay": "one", "video": true},
  "accounts_per_second": 2.4,
  "catch_up_per_second": 50
}
JSON

cat > "$out/prometheus.yaml" <<'YAML'
global: { scrape_interval: 5s }
scrape_configs:
  - job_name: services
    static_configs:
      - { targets: [chat-1:9100, chat-2:9100, chat-3:9100], labels: { service: chat } }
      - { targets: [connection-1:9100, connection-2:9100], labels: { service: connection } }
      - { targets: [user:9100], labels: { service: user } }
      - { targets: [group:9100], labels: { service: group } }
      - { targets: [presence:9100], labels: { service: presence } }
      - { targets: [media:9100], labels: { service: media } }
      - { targets: [call:9100], labels: { service: call } }
      - { targets: [notification:9100], labels: { service: notification } }
  - job_name: bookie
    static_configs:
      - { targets: [bookie-1:8000], labels: { host: bookie-1, cluster: bookie } }
      - { targets: [bookie-2:8000], labels: { host: bookie-2, cluster: bookie } }
      - { targets: [bookie-3:8000], labels: { host: bookie-3, cluster: bookie } }
      - { targets: [bookie-4:8000], labels: { host: bookie-4, cluster: bookie } }
  - job_name: gateway
    metrics_path: /stats/prometheus
    static_configs: [{ targets: [gateway:9901], labels: { service: gateway } }]
  - job_name: agents
    static_configs: [{ targets: [chatload-agent:7071], labels: { host: docker, cluster: local } }]
  - job_name: monitor
    static_configs: [{ targets: [host.docker.internal:17073] }]
YAML

set -m # Ctrl-C must reach only this script, which then ends the others in order
children=()
finish() {
  code=$?
  trap - EXIT INT TERM
  for ((i = ${#children[@]} - 1; i >= 0; i--)); do
    kill -TERM "${children[i]}" 2>/dev/null || true
    wait "${children[i]}" 2>/dev/null || true
  done
  docker logs chatload-agent > "$out/agent.log" 2>&1 || true
  docker rm --force --volumes chatload-agent chatload-prometheus > /dev/null 2>&1 || true
  exit "$code"
}
trap finish EXIT INT TERM

# answers waits until a page is there.
answers() {
  for _ in {1..60}; do
    if curl --silent --fail --output /dev/null "$1"; then return; fi
    sleep 0.5
  done
  echo "nothing answers at $1; see $out" >&2
  exit 1
}

docker rm --force --volumes chatload-agent chatload-prometheus > /dev/null 2>&1 || true
# The agent sees the machine of Docker, not the Mac around it.
docker run --detach --name chatload-agent --network "${project}_default" --publish 127.0.0.1:17072:7071 --user 0 \
  --volume /var/run/docker.sock:/var/run/docker.sock --volume "$PWD/.load/bin/load-linux:/load:ro" --env LOAD_TOKEN \
  --entrypoint /load "$image" agent -listen 0.0.0.0:7071 -docker /var/run/docker.sock -project "$project" -data /prometheus/agent -since 1m > /dev/null
docker run --detach --name chatload-prometheus --network "${project}_default" --publish 127.0.0.1:17074:9090 \
  --volume "$out/prometheus.yaml:/etc/prometheus/prometheus.yml:ro" "$image" > /dev/null
answers http://127.0.0.1:17072/metrics
answers http://127.0.0.1:17074/-/ready

"$load" worker -listen 127.0.0.1:17070 -data "$out/worker-chat" 2> "$out/worker-chat.log" &
children+=($!)
"$load" worker -listen 127.0.0.1:17071 -data "$out/worker-media" 2> "$out/worker-media.log" &
children+=($!)
"$load" monitor -config "$out/run.json" -listen 127.0.0.1:17073 -out "$out/monitor" 2> "$out/monitor.log" &
monitor=$!
children+=("$monitor")
answers http://127.0.0.1:17073/metrics

# The plans that look for a limit decide after each stage by themselves whether the load may grow. The
# others go on after a missed goal, because a laptop misses them early.
go_on=(-go-on)
case $profile in axes_small | fixed_small | bk_small) go_on=() ;; esac
"$load" run -config "$out/run.json" -out "$out/runs" ${go_on[@]+"${go_on[@]}"} "$@" 2> "$out/run.log" &
runner=$!
# A run that is stopped still ends in order, and then has a report.
trap 'kill -TERM "$runner" 2> /dev/null || true' INT TERM
good=0
wait "$runner" || good=$?
while kill -0 "$runner" 2> /dev/null; do # only the wait was interrupted
  good=0
  wait "$runner" || good=$?
done
trap finish INT TERM

# The monitor fetches the last lines before it ends. After that the report can
# read everything.
sleep 5
kill -TERM "$monitor"
wait "$monitor" || echo "the monitor ended with an error; see $out/monitor.log" >&2
"$load" report -out "$out/runs" -monitor "$out/monitor" -close "$out" > "$out/report.md"
echo "$out"
exit "$good"
