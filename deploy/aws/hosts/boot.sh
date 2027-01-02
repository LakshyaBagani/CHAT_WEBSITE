#!/usr/bin/env bash
# Sets up one machine at its first start: boot.sh <name> <bucket> <run id>
#
# Called as root by the user data, in /opt/load-test, after this folder was
# copied there. What it prints is in the system journal, so the agent collects
# it. It may be run again by hand after a failure.
set -euo pipefail
umask 022

name=$1 bucket=$2 run_id=$3
run=s3://$bucket/runs/$run_id
here=/opt/load-test
cd "$here"
chmod 755 . && chmod -R u=rwX,go=rX hosts

# again <command>...: up to 5 times, because one lost connection must not leave
# the fleet without a machine
again() {
  local try
  for try in 1 2 3 4 5; do
    "$@" && return
    sleep $((try * 3))
  done
  echo "failed 5 times: $*" >&2
  return 1
}
# fetch <key in the bucket> <file>
fetch() {
  mkdir -p "$(dirname "$2")"
  again aws s3 cp --only-show-errors "$1" "$2"
}
load_images() { aws s3 cp --only-show-errors "s3://$bucket/images/$role.tar.gz" - | docker load; }

fetch "$run/fleet.json" fleet.json
me() { jq -r --arg name "$name" ".hosts[] | select(.name == \$name) | $1" fleet.json; }
role=$(me .role)
echo "== $name is a machine for: $role"
# A machine asks AWS where it is, and starts nothing if that is another place. The id of
# a zone is the same in every account; the name is not.
place=$(jq -er .placement.zone_id fleet.json)
token=$(again curl -fsS -m 5 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token)
at=$(again curl -fsS -m 5 -H "X-aws-ec2-metadata-token: $token" http://169.254.169.254/latest/meta-data/placement/availability-zone-id)
if [ "$at" != "$place" ] || [ "$(me .zone_id)" != "$place" ]; then
  echo "$name is in $at, and the whole test must be in $place. Nothing starts here." >&2
  exit 1
fi
if [ "$role" = control ]; then # early, so that ready.sh can say what is missing
  install -m 755 hosts/ready.sh hosts/first-look.sh hosts/test.sh hosts/live.sh /usr/local/bin/
fi
# The programs that the control host may start again here, if there are any.
jq -r --arg role "$role" '.repair.services[$role] // [] | .[]' fleet.json >repair.services
[ ! -s repair.services ] || install -m 755 hosts/repair.sh /usr/local/bin/

# ---- Limits of the system ----

install -D -m 644 hosts/sysctl.conf /etc/sysctl.d/90-load-test.conf
install -D -m 644 hosts/modprobe.conf /etc/modprobe.d/90-load-test.conf
sysctl --quiet --ignore --load /etc/sysctl.d/90-load-test.conf

# ---- Disks: each is known by its size ----

paths=/
while read -r gb mount; do
  paths=$paths,$mount
  mountpoint -q "$mount" && continue
  disk=$(lsblk --bytes --nodeps --noheadings --paths --raw --output NAME,SIZE | awk -v size=$((gb * 1024 ** 3)) '$2 == size { print $1 }')
  if [ "$(wc -w <<<"$disk")" != 1 ]; then
    echo "expected one disk of $gb GB for $mount, found: ${disk:-none}" >&2
    exit 1
  fi
  blkid "$disk" >/dev/null || mkfs.xfs -q "$disk"
  mkdir -p "$mount"
  echo "UUID=$(blkid -s UUID -o value "$disk") $mount xfs defaults,noatime 0 0" >>/etc/fstab
  mount "$mount"
done < <(me '.disks[] | "\(.gb) \(.mount)"')

# ---- Secrets of this role, for root and for the one container that has a file ----

(
  umask 077
  again aws s3 cp --only-show-errors --recursive "$run/secrets/$role/" secrets
  [ -s secrets/load.env ]
)
if [ -d secrets/keys ]; then
  chmod 711 secrets
  chown -R 65532:65532 secrets/keys # the user of our images
fi

# ---- Docker ----

if [ "$role" != worker ]; then
  again dnf install --assumeyes --quiet docker
  mkdir -p /etc/docker
  cp hosts/docker.json /etc/docker/daemon.json
  plugin=/usr/local/lib/docker/cli-plugins/docker-compose
  fetch "s3://$bucket/images/bin/docker-compose" "$plugin"
  chmod 755 "$plugin"
  systemctl enable --now docker
  usermod --append --groups docker ec2-user
fi

# ---- The load tool: as agent on every machine, before anything else starts ----

if ! id load >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /sbin/nologin load
fi
usermod --append --groups systemd-journal load
docker=
if [ "$role" != worker ]; then
  usermod --append --groups docker load
  docker="-docker /var/run/docker.sock"
fi
if [ "$role" = worker ]; then
  install -d -o load -g load -m 700 /var/lib/load
  paths=$paths,/var/lib/load
fi
if ! [ -x /usr/local/bin/load ]; then
  fetch "s3://$bucket/images/bin/load" /usr/local/bin/load.new
  chmod 755 /usr/local/bin/load.new
  mv /usr/local/bin/load.new /usr/local/bin/load
fi
echo "AGENT_OPTIONS=$docker -disk $paths" >agent.env
cp hosts/*.service hosts/*.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now load-agent

# ---- What this machine is for ----

python3 hosts/render.py fleet.json "$name" hosts/local rendered
if [ "$role" = worker ]; then
  systemctl enable --now load-worker
  echo "== $name is ready"
  exit 0
fi

fetch "s3://$bucket/images/images.env" images.env
again load_images
case $role in
  app) chown 65532:65532 /var/lib/chat-index ;; # the user of our images
  kafka)
    fetch "s3://$bucket/images/bin/jmx-exporter.jar" bin/jmx-exporter.jar
    chown 1000:1000 /var/lib/kafka # the user of the Kafka image
    ;;
  control) # the end-to-end tests, for first-look.sh
    fetch "s3://$bucket/images/bin/e2e" /usr/local/bin/e2e.new
    chmod 755 /usr/local/bin/e2e.new && mv /usr/local/bin/e2e.new /usr/local/bin/e2e
    ;;
esac

# "stack" is docker compose with the file of this machine: stack ps, stack logs
# chat, stack restart chat.
env_files=
for file in images.env rendered/host.env secrets/secrets.env; do
  [ -s "$file" ] && env_files="$env_files --env-file $here/$file"
done
cat >/usr/local/bin/stack <<SCRIPT
#!/bin/sh
exec docker compose$env_files --file $here/hosts/$role.compose.yaml "\$@"
SCRIPT
chmod 755 /usr/local/bin/stack

case $role in
  app)
    # The databases need their tables first: see jobs.sh.
    until aws s3 cp --only-show-errors "$run/state/databases-are-ready" databases-are-ready 2>/dev/null; do sleep 3; done
    stack up --detach
    ;;
  control)
    chown load:load /var/lib/load
    install -o load -g load -m 644 rendered/run.json /var/lib/load/run.json
    install -o load -g load -m 644 rendered/budget.json /var/lib/load/budget.json
    install -d -o 65534 -g 65534 /var/lib/load/prometheus # the user of its image
    echo "UPLOAD_TO=$run/evidence" >upload.env
    systemctl enable --now load-upload.timer
    stack up --detach prometheus grafana
    bash hosts/jobs.sh "$run"
    ;;
  *)
    stack up --detach
    ;;
esac
echo "== $name is ready"
