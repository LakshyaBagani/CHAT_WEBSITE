#!/usr/bin/env bash
# Proves that the app is built and runs with BookKeeper as the only store of messages,
# and without Cassandra. It works on a clean copy of the files that git knows, with names,
# ports (3nnnn), volumes and secrets of its own, and removes only what it has made.
#
#   scripts/verify-bkonly.sh [part...]
#
#   static       no driver, setting, container, alert or file of Cassandra; every mention
#                that is left is on the list in scripts/verify/mentions.txt
#   build        all programs, tests, the bridge and the images
#   stack        all eight services from empty storage: the life of messages through the
#                gateway, failures, nothing confirmed while BookKeeper is away, and no
#                connection to port 9042
#   integration  the tests that start containers: Chat and its store with a real BookKeeper,
#                and those of the other services
#   tests        all tests that need no containers, with the race detector
#
# Without a part it runs all of them. It ends with 1 if anything is wrong, and with 3 if
# nothing is wrong but something was left out: such a run proves only the steps that it
# calls ok.
#
#   EVIDENCE   folder for the output; a new one if it is not set. If a container test of
#              Chat fails, the logs of its servers are there in servers/
#   MIN_FREE   GB that must be free on the disk, 20
#   GOPROXY    "off" if nothing may be downloaded
#   BRIDGE_TARGET  the folder "target" of a bridge that was built elsewhere, for a machine
#              without Maven
#   SEED_FAULT "mention": puts Cassandra into the settings of Chat in the copy. The run
#              must fail then. So one can see that the check finds it
#
# It needs Docker with 9 GB for the stack, Go, Java 17 with Maven, and Python 3. The base
# images must be there already: see deploy/compose.yaml.
set -u # no pipefail: "grep ... | none" is right when grep finds nothing

project=bkonly
bridge=bkonly0
root=$(cd "$(dirname "$0")/.." && pwd)
parts=("$@")
all=(static build stack integration tests)
[ ${#parts[@]} -gt 0 ] || parts=("${all[@]}")
steps=(copy files mentions dependencies configuration build-go build-bridge build-images
  start containers e2e failures port-9042 fleet-files integration tests)
evidence=${EVIDENCE:-$(mktemp -d "${TMPDIR:-/tmp}/verify-bkonly.XXXXXX")}
mkdir -p "$evidence"
evidence=$(cd "$evidence" && pwd)
copy=$(mktemp -d "${TMPDIR:-/tmp}/verify-bkonly-copy.XXXXXX")
copy=$(cd "$copy" && pwd -P)
verify=$copy/scripts/verify
arch=$(docker version --format '{{.Server.Arch}}' 2>/dev/null)
services=(call chat connection group media notification presence user)
results=() ran=" " bad=0 up=""

say() { printf '%s  %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$evidence/summary.txt"; }

# step NAME COMMAND...: runs a command, keeps its output in NAME.txt, and notes the result.
step() {
  local name=$1 begin=$SECONDS
  shift
  ran+="$name "
  if "$@" >"$evidence/$name.txt" 2>&1; then
    results+=("ok    $name ($((SECONDS - begin)) s)")
    say "ok: $name"
  else
    results+=("FAIL  $name, see $evidence/$name.txt")
    bad=1
    say "FAIL: $name"
    tail -25 "$evidence/$name.txt" | sed 's/^/      /'
    return 1
  fi
}

compose() {
  local files=(-f deploy/compose.yaml) f
  for f in deploy/services/*.yaml; do files+=(-f "$f"); done
  docker compose --project-directory deploy --env-file deploy/.env "${files[@]}" "$@"
}

finish() {
  local code=$?
  trap - EXIT INT TERM
  if [ -n "$up" ]; then
    cd "$copy" && compose ps --all >"$evidence/containers.txt" 2>&1
    compose logs --no-color --timestamps 2>/dev/null | gzip >"$evidence/stack.log.gz"
    compose down --volumes --timeout 30 >/dev/null 2>&1 || say "The stack $project is not removed"
  fi
  docker rm --force "$project-portwatch" >/dev/null 2>&1
  cd "$evidence"
  rm -rf "$copy"
  # These are only there if a test of Chat has failed or was cut off. The text is that of
  # all messages of the tests; the servers must not log it.
  if [ -d "$evidence/servers" ]; then
    find "$evidence/servers" -name '*.log' | while IFS= read -r f; do
      LC_ALL=C sed 's/very private words/[text]/g' "$f" | gzip >"$f.gz" && rm "$f"
    done
  fi
  local s out=0
  for s in "${steps[@]}"; do
    if [[ $ran != *" $s "* ]]; then
      results+=("SKIPPED  $s") out=1
    elif ! printf '%s\n' "${results[@]}" | grep -qE "^(ok  |FAIL)  $s( |,)"; then
      results+=("NOT FINISHED  $s") bad=1
    fi
  done
  [ "$code" = 0 ] && code=$bad
  [ "$code" = 0 ] && [ "$out" = 1 ] && code=3
  {
    printf '\nResult\n'
    printf '  %s\n' "${results[@]}"
    grep -hs '^LEFT OUT' "$evidence"/{e2e,failures,integration,tests}.txt | sort -u | sed 's/^/  /' | tee "$evidence/leftout.txt"
    case $code in
      0) [ ! -s "$evidence/leftout.txt" ] && echo "  Everything is right." || echo "  Everything is right, but see LEFT OUT." ;;
      3) echo "  Nothing is wrong, but this is not the whole proof: see SKIPPED." ;;
      *) echo "  NOT RIGHT" ;;
    esac
    echo "  KNOWN LIMIT: with the deployed checkpoint settings a shard move takes longer than 2 s"
    echo "  exit $code, $((SECONDS / 60)) minutes"
  } | tee -a "$evidence/summary.txt"
  echo "  Output: $evidence"
  exit "$code"
}
trap finish EXIT
trap 'exit 130' INT TERM

clean_copy() {
  cd "$root" || return
  # Files that were deleted but are still in the index are left out.
  git ls-files -z --cached --others --exclude-standard | while IFS= read -r -d '' f; do
    [ -e "$f" ] && printf '%s\0' "$f"
  done | tar --null -T - -cf - | tar -xf - -C "$copy" || return
  cd "$copy" || return
  find . -name .env -o -name '*.pem' -o -name aws.env | none "secret in the copy" || return
  [ -f go.work ] && [ -f services/chat/cmd/chat/main.go ] || return
  git -C "$root" rev-parse HEAD
  echo "$(git -C "$root" status --porcelain | wc -l | tr -d ' ') files differ from this commit"
  find . -type f | LC_ALL=C sort | xargs shasum -a 256 >"$evidence/files.sha256"
  shasum -a 256 "$evidence/files.sha256"
}

enough_disk() {
  local free
  free=$(($(df -Pk "$copy" | awk 'NR==2 {print $4}') / 1048576))
  echo "$free GB are free"
  [ "$free" -ge "${MIN_FREE:-20}" ]
}

modules() { sed -n 's|^	\./||p' go.work; }

# ---- static

# none DESCRIPTION: reads lines; there must be no line.
none() {
  local found
  found=$(cat)
  if [ -n "$found" ]; then
    printf '%s:\n%s\n' "$1" "$found"
    return 1
  fi
  echo "no $1"
}

no_cassandra_files() {
  local ok=0
  find . \( -name '*.cql' -o -iname '*cassandra*' \) -not -name CASSANDRA_WRITE_OPTIMIZATION_REPORT.md | none "file of Cassandra" || ok=1
  find services/chat \( -name migrations -o -name 'chat-bk*' \) | none "migration or second program of Chat" || ok=1
  grep -rnIiE 'cassandra|gocql|nodetool|cqlsh|:9042|_CQL' --include='*.go' --include='*.mod' --include='*.sum' --include='*.work' --include='*.java' --include='pom.xml' \
    --include='*.yaml' --include='*.yml' --include='*.json' --include='*.sh' --include='*.py' --include='*.env*' --include='*.conf' --include='Dockerfile*' \
    . | grep -vE '^\./(scripts/|test/load/site/site_test\.go)' | none "mention in code, settings, alerts or containers" || ok=1
  return $ok
}

mentions() {
  local ok=0 file why
  while read -r file; do
    why=$(awk -F '\t' -v f="$file" '$1 == f {print $2}' "$verify/mentions.txt")
    if [ -z "$why" ]; then
      ok=1 why="NOT ON THE LIST"
    fi
    printf '%4d  %s: %s\n' "$(grep -ci cassandra "$file")" "$file" "$why"
  done < <(grep -rIil cassandra . | sed 's|^\./||' | LC_ALL=C sort)
  return $ok
}

dependencies() {
  local ok=0 m
  for m in $(modules); do
    (cd "$m" && go list -deps -test -tags integration,e2e,chaos,verify ./...) >"$evidence/packages.$(basename "$m").txt" || ok=1
    grep -iE 'gocql|cassandra' "$evidence/packages.$(basename "$m").txt" | none "package of the driver in $m" || ok=1
    (cd "$m" && GOWORK=off go mod tidy -diff) || ok=1
  done
  return $ok
}

configuration() {
  compose --profile '*' config --format json >"$evidence/compose.json" || return
  grep -inE 'cassandra|9042|cql' "$evidence/compose.json" | none "container, setting or port of Cassandra in the stack" &&
    python3 "$verify/own.py" --check "$evidence/compose.json" "$project"
}

static() {
  step files no_cassandra_files
  step mentions mentions
  step dependencies dependencies
  step configuration configuration
}

# ---- build

build_go() {
  local m
  test -z "$(gofmt -l .)" || { gofmt -l .; return 1; }
  for m in $(modules); do
    (cd "$m" && go build ./... && go vet ./... && go vet -tags integration,e2e ./... && go vet -tags chaos ./... && go vet -tags verify ./... && GOWORK=off go build ./...) || return
  done
}

build_bridge() {
  if [ -n "${BRIDGE_TARGET:-}" ]; then
    echo "NOT BUILT HERE: taken from $BRIDGE_TARGET"
    cp -R "$BRIDGE_TARGET" services/chat/bridge/target || return
    shasum -a 256 services/chat/bridge/target/bridge-1.jar
    return
  fi
  mvn --batch-mode $([ "${GOPROXY:-}" = off ] && echo --offline) --file services/chat/bridge/pom.xml package || return
  shasum -a 256 services/chat/bridge/target/bridge-1.jar
  find services/chat/bridge/target/lib -iname '*cassandra*' | none "jar of Cassandra"
}

# Programs are compiled here, as the first stage of the image does, and the last stage
# of the same Dockerfile makes the image. So no module has to be downloaded for it.
build_images() {
  local s out=$copy/out
  sed -i.old '/^# syntax=/d' deploy/image/Dockerfile # it would be downloaded
  for s in "${services[@]}"; do
    rm -rf "$out" && mkdir -p "$out/out/index" || return
    CGO_ENABLED=0 GOOS=linux GOARCH=$arch GOWORK=off go build -trimpath -ldflags="-s -w" -o "$out/out/ready" deploy/image/ready.go || return
    (cd "services/$s" && CGO_ENABLED=0 GOOS=linux GOARCH=$arch GOWORK=off go build -trimpath -ldflags="-s -w" -o "$out/out/service" "./cmd/$s") || return
    go version -m "$out/out/service" | grep -iE 'gocql|cassandra' | none "driver in the program $s" || return
    LC_ALL=C grep -aciE 'cassandra|gocql' "$out/out/service" | grep -v '^0$' | none "word of Cassandra in the program $s" || return
    docker build --quiet --pull=false --network none --build-context "build=$out" --build-arg "SERVICE=$s" --file deploy/image/Dockerfile --tag "$project/$s" . || return
  done
  docker build --quiet --pull=false --network none --file deploy/image/bookkeeper.Dockerfile --tag "$project/bookkeeper" . || return
}

build() {
  step build-go build_go
  step build-bridge build_bridge && step build-images build_images
}

# ---- tests

unit_tests() {
  local m files=() ok=0 few=()
  for m in $(modules); do
    find "$m" -name '*_test.go' | grep -q . || continue # proto: only generated code
    # The load tool is tested in real time, with phones that are online for half a second. With
    # many of these tests side by side, 8 cores are too slow for them.
    few=(); [ "$m" = test/load ] && few=(-p=1 -parallel=3)
    (cd "$m" && go test -json -race -count=1 -timeout 100m ${few[@]+"${few[@]}"} ./...) >"$evidence/unit.$(basename "$m").json" 2>&1
    files+=("$evidence/unit.$(basename "$m").json")
  done
  # The index on the disk is the other way to keep the rows; the same tests must hold.
  (cd services/chat && BK_TEST_INDEX=1 go test -json -race -count=1 -timeout 20m ./internal/bkstore) >"$evidence/unit.chat-index.json" 2>&1
  python3 "$verify/tests.py" "${files[@]}" "$evidence/unit.chat-index.json" || ok=1
  return $ok
}

# Copies and ticks go through Kafka when a server has too many of them, and a server asks
# ZooKeeper then. The tests above hardly meet this way, so here it is the only one.
slow_way() {
  local part parts=("calm" "ticks of each device" "killed receivers" "a minute without Kafka" "ZooKeeper away" "replaced while paused" "nothing is left") ok=0
  (cd services/chat && CHAT_TEST_LOGS="$evidence/servers" CHAT_TEST_SETTINGS="CHAT_RELAY=false CHAT_PLAIN_PROVES=false" \
    go test -json -race -count=1 -timeout 45m -tags integration -run "^TestChatAsInProduction\$/^($(IFS='|'; echo "${parts[*]}"))\$" ./internal/integration) >"$evidence/integration.chat-slow.json" 2>&1
  for part in "${parts[@]}"; do # go test says nothing about a name that it does not find
    grep -q "\"Action\":\"pass\".*\"Test\":\"TestChatAsInProduction/${part// /_}\"" "$evidence/integration.chat-slow.json" || { echo "slow way: no pass of \"$part\""; ok=1; }
  done
  return $ok
}

integration_tests() {
  local m files=() ok=0
  docker image inspect "$project/bookkeeper" >/dev/null || return
  rm -rf "$evidence/servers"
  # Lanes are on in deploy/, with these times.
  (cd services/chat && CHAT_TEST_LOGS="$evidence/servers" TEST_LANES=5ms,20ms go test -json -race -count=1 -timeout 90m -p 1 -tags integration ./internal/bkstore ./internal/events ./internal/redis ./internal/integration) >"$evidence/integration.chat.json" 2>&1
  files+=("$evidence/integration.chat.json")
  slow_way || ok=1
  files+=("$evidence/integration.chat-slow.json")
  for m in $(modules); do
    [ "$m" != services/chat ] && grep -rqs --include='*_test.go' '^//go:build integration' "$m" || continue
    (cd "$m" && go test -json -race -count=1 -timeout 20m -p 2 -tags integration ./...) >"$evidence/integration.$(basename "$m").json" 2>&1
    files+=("$evidence/integration.$(basename "$m").json")
  done
  python3 "$verify/tests.py" "${files[@]}" || ok=1
  ps -axo pid=,command= | grep -E 'TestChat|TestHistory|TestCluster' | grep -v grep | none "server that a test has left behind" || ok=1
  [ "$ok" = 0 ] && rm -rf "$evidence/servers"
  return $ok
}

# ---- stack

start_watching() {
  docker rm --force "$project-portwatch" >/dev/null 2>&1
  (cd scripts/verify && CGO_ENABLED=0 GOOS=linux GOARCH=$arch GOWORK=off go build -o "$copy/portwatch" portwatch.go) || return
  # It listens to the network of this stack only. alpine is there for the gateway's checks.
  docker create --pull never --name "$project-portwatch" --network host --cap-add NET_RAW alpine /portwatch "$bridge" 9042 || return
  docker cp "$copy/portwatch" "$project-portwatch:/portwatch" && docker start "$project-portwatch" || return
  sleep 1
  docker logs "$project-portwatch" 2>&1 | grep "watching $bridge"
}

start_stack() {
  docker ps --all --quiet --filter "label=com.docker.compose.project=$project" | none "older container of $project" || return
  docker volume ls --quiet --filter "label=com.docker.compose.project=$project" | none "older volume of $project: the storage is empty" || return
  deploy/scripts/dev-secrets.sh >/dev/null && deploy/scripts/generate-keys.sh >/dev/null || return
  # The services run as another user. On Linux that one could not read the key, which
  # is made for this run only; nobody else gets into the folder of the copy (mode 700).
  chmod 755 deploy/keys && chmod 644 deploy/keys/*.pem || return
  up=yes
  compose up --no-start --no-build --pull never --quiet-pull || return
  start_watching || return
  compose up --detach --no-build --pull never --quiet-pull || return
  deploy/scripts/wait-healthy.sh 420
}

right_containers() {
  local ok=0 s id ids
  ids=$(docker ps --quiet --filter "label=com.docker.compose.project=$project")
  for s in call chat-1 chat-2 chat-3 connection-1 connection-2 group media notification presence user gateway kafka zookeeper redis postgres bookie-1 bookie-2 bookie-3 bookie-4 bridge-1 bridge-2 bridge-3; do
    id=$(docker ps --quiet --filter "label=com.docker.compose.project=$project" --filter "label=com.docker.compose.service=$s")
    [ -n "$id" ] || { echo "$s does not run"; ok=1; }
  done
  # Only the names of the settings: the values can be secret.
  docker inspect --format '{{.Name}} {{.Config.Image}} {{range .Config.Env}}{{index (split . "=") 0}} {{end}}' $ids | tee "$evidence/settings.txt" |
    grep -i cassandra | none "image or setting of Cassandra in a container" || ok=1
  docker exec "$(docker ps --quiet --filter "label=com.docker.compose.project=$project" --filter label=com.docker.compose.service=bookie-1)" \
    bash -c 'grep -E "^journal(SyncData|WriteData)=" /conf/bookie.conf' || ok=1
  return $ok
}

through_the_gateway() {
  (cd test/e2e && go test -json -race -tags "$1" -count=1 -parallel 32 -timeout "$2" .) >"$evidence/$1.json" 2>&1
  python3 "$verify/tests.py" "$evidence/$1.json"
}

no_connection() {
  local before after bookie
  before=$(docker logs "$project-portwatch" 2>&1 | grep -c '^try')
  # The control: one real try must be seen, or the count says nothing.
  bookie=$(docker ps --quiet --filter "label=com.docker.compose.project=$project" --filter label=com.docker.compose.service=bookie-1)
  docker exec "$bookie" bash -c 'exec 3<>/dev/tcp/zookeeper/9042' 2>/dev/null
  sleep 2
  after=$(docker logs "$project-portwatch" 2>&1 | grep -c '^try')
  docker stop "$project-portwatch" >/dev/null
  docker logs "$project-portwatch" 2>&1
  echo "before the control: $before tries; after it: $after"
  [ "$before" = 0 ] && [ "$after" -gt 0 ]
}

stack() {
  local s
  for s in "${services[@]}" bookkeeper; do
    docker image inspect "$project/$s" >/dev/null 2>&1 || { step build-bridge build_bridge && step build-images build_images; break; }
  done
  step start start_stack || return
  step containers right_containers
  step e2e through_the_gateway e2e 10m
  step failures through_the_gateway chaos 30m
  step port-9042 no_connection
}

say "parts: ${parts[*]}"
step copy clean_copy || exit 1
cd "$copy" || exit 1
python3 "$verify/own.py" "$copy" "$project" || exit 1
touch deploy/.env
[ ! -s deploy/.env.example ] || deploy/scripts/dev-secrets.sh >/dev/null
case ${SEED_FAULT:-} in
  "") ;;
  mention) echo '# CASSANDRA_HOSTS: cassandra:9042' >>deploy/services/chat.yaml; say "seeded fault: a setting of Cassandra for Chat" ;;
  *) say "no fault $SEED_FAULT"; exit 2 ;;
esac
for part in "${parts[@]}"; do
  enough_disk >>"$evidence/disk.txt" || { bad=1; say "Less than ${MIN_FREE:-20} GB are free: $part and the rest are left out"; break; }
  case $part in
    static) static ;;
    build) build ;;
    tests) step tests unit_tests ;;
    integration) step fleet-files deploy/aws/check-files.sh; step integration integration_tests ;;
    stack) stack ;;
    *) say "no part $part"; exit 2 ;;
  esac
done
