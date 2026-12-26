#!/usr/bin/env python3
"""Works out the settings of one machine from fleet.json.

    render.py <fleet.json> <machine> <folder with the local files> <output folder>

Files that also exist in the local setup (deploy/envoy/envoy.yaml and others) are
not copied and edited by hand: they are read, and only what must differ here is
replaced. Each replacement says how often it must fit, so that a change of the
local file cannot silently break it. Needs only Python 3.9.
"""

import ipaddress
import json
import os
import re
import sys

# The ports on an app server: 8000, 9000 and 9100 plus this number.
PORTS = {
    "chat": 1, "connection": 4, "user": 6, "group": 7,
    "presence": 8, "media": 9, "notification": 10, "call": 11,
}  # fmt: skip
WORKER_LOGINS = 1000  # a second, for each worker at each gateway
PARTITIONS = 24  # of the topics that have 6 locally
VNODES = 16


def change(text, old, new, times=1):
    found = text.count(old)
    if found != times:
        raise ValueError(f"expected {times} x {old!r} and found {found}: the local file has changed")
    return text.replace(old, new)


def of_role(fleet, role):
    return sorted((h for h in fleet["hosts"] if h["role"] == role), key=lambda h: h["number"])


def addresses(fleet, role, port):
    return [f"{h['ip']}:{port}" for h in of_role(fleet, role)]


def everything(fleet):
    return [h for role in ROLES for h in of_role(fleet, role)]


# ---- Chat: which server stands for which shards ----


def candidates(servers, shards):
    """For each server, its shards. Every shard has 3 servers.

    The servers are in groups of 3 or 4, and each group has shards of its own. The
    masters even out by themselves, also after crashes (docs/LLD.md, section 3),
    and in such groups they always end with at most one for each server.
    """
    if servers < 3 or servers == 5 or not shards <= servers <= 2 * shards:
        raise ValueError(f"{shards} shards do not fit {servers} servers")
    groups = servers // 3
    limits = [group * servers // groups for group in range(groups + 1)]
    lists = [[] for _ in range(servers)]
    for shard in range(shards):
        home = shard * servers // shards
        first, end = next(g for g in zip(limits, limits[1:]) if g[0] <= home < g[1])
        for i in range(3):
            lists[first + (home - first + i) % (end - first)].append(shard)
    return lists


# ---- One function for each kind of machine: {file name: text} ----


def app(fleet, host, local):
    servers, shards = of_role(fleet, "app"), fleet["shards"]
    at = servers.index(host)
    media_servers = of_role(fleet, "media")
    return {
        "host.env": env(
            HOST_NUMBER=host["number"],
            HOST_IP=host["ip"],
            KAFKA_BROKERS=",".join(addresses(fleet, "kafka", 9092)),
            ZOOKEEPER_SERVERS=",".join(addresses(fleet, "kafka", 2181)),
            CASSANDRA_HOSTS=",".join(addresses(fleet, "cassandra", 9042)),
            POSTGRES_ADDR="{host}:{port}".format(**fleet["postgres"]),
            REDIS_ADDR="{host}:{port}".format(**fleet["redis"]),
            CHAT_SHARDS=",".join(shards[s] for s in candidates(len(servers), len(shards))[at]),
            MEDIA_IP=media_servers[at % len(media_servers)]["ip"],
            MEDIA_BUCKET_HOST=f"{fleet['media_bucket']}.s3.{fleet['region']}.amazonaws.com",
            AWS_REGION=fleet["region"],
        ),
        "envoy.yaml": gateway(local("envoy.yaml"), [w["ip"] for w in of_role(fleet, "worker")]),
    }


def gateway(text, workers):
    """The local gateway, for this machine, and with a login limit that fits the workers."""
    for service in ("user", "connection", "group", "media", "notification", "call"):
        text = change(
            text,
            f"address: {service}, port_value: 8080",
            f"address: 127.0.0.1, port_value: {8000 + PORTS[service]}",
        )
    # The limit for logins is 5 a second for each address. A worker logs in
    # thousands of users from one address. Everybody else keeps the limit of 5.
    limit = "- entries: [{ key: remote_address }]\n"
    line = next(line for line in text.splitlines() if line.strip() + "\n" == limit)
    margin = line[: line.index("-")]
    more = f"{margin}# LOAD TEST ONLY: the workers, each of which plays thousands of users.\n"
    for ip in workers:
        more += f"{margin}- entries: [{{ key: remote_address, value: {ip} }}]\n"
        more += f"{margin}  token_bucket: {{ max_tokens: {WORKER_LOGINS}, tokens_per_fill: {WORKER_LOGINS}, fill_interval: 1s }}\n"
    return change(text, margin + limit, more + margin + limit)


def cassandra(fleet, host, _):
    nodes = of_role(fleet, "cassandra")
    return {
        "host.env": env(
            HOST_IP=host["ip"],
            CASSANDRA_SEEDS=",".join(n["ip"] for n in nodes[:3]),
            CASSANDRA_TOKENS=",".join(map(str, tokens(len(nodes), nodes.index(host)))),
        )
    }


def tokens(nodes, at):
    """Every node gets 16 places, and all places are equally far apart."""
    places = nodes * VNODES
    return [-(2**63) + place * 2**64 // places for place in range(at, places, nodes)]


def kafka(fleet, host, _):
    brokers = of_role(fleet, "kafka")
    return {
        "host.env": env(
            HOST_NUMBER=host["number"],
            HOST_IP=host["ip"],
            KAFKA_VOTERS=",".join(f"{b['number']}@{b['ip']}:9093" for b in brokers),
            ZOOKEEPER_ENSEMBLE=" ".join(f"server.{b['number']}={b['ip']}:2888:3888;2181" for b in brokers),
        )
    }


def media(fleet, host, local):
    # LiveKit reports to the Call service of one app server; any of them will do.
    apps = of_role(fleet, "app")
    call = apps[of_role(fleet, "media").index(host) % len(apps)]["ip"]
    text = local("livekit.yaml")
    text = change(text, "tcp_port: 17881", "tcp_port: 7881")
    text = change(text, "udp_port: 17882", "udp_port: 7882-7892")
    text = change(text, "api_key: chatapp", "api_key: loadtest")
    text = change(text, "http://call:8080/", f"http://{call}:{8000 + PORTS['call']}/")
    peers = ipaddress.ip_network(fleet["test_range"])
    return {
        "host.env": env(
            HOST_IP=host["ip"], REDIS_ADDR="{host}:{port}".format(**fleet["redis"]), TEST_RANGE=f"{peers[0]}-{peers[-1]}"
        ),
        "livekit.yaml": text + "prometheus:\n  port: 6789\n",
    }


def worker(fleet, host, _):
    return {}


def control(fleet, host, local):
    topics = local("topics.txt").splitlines()
    hot = [line.split() for line in topics if line and not line.startswith("#")]
    return {
        "host.env": env(
            CASSANDRA_HOSTS=",".join(addresses(fleet, "cassandra", 9042)),
            CASSANDRA_FIRST=of_role(fleet, "cassandra")[0]["ip"],
            ZOOKEEPER_SERVERS=",".join(addresses(fleet, "kafka", 2181)),
            POSTGRES_HOST=fleet["postgres"]["host"],
            POSTGRES_ADDR="{host}:{port}".format(**fleet["postgres"]),
            REDIS_ADDR="{host}:{port}".format(**fleet["redis"]),
            RING=" ".join(fleet["shards"]),
        ),
        "run.json": json.dumps(run(fleet), indent=2) + "\n",
        "prometheus.yaml": json.dumps(prometheus(fleet), indent=2) + "\n",  # JSON is YAML too
        "keyspace.cql": change(local("keyspace.cql"), "'datacenter1': 1", "'datacenter1': 3"),
        "topics.txt": "".join(
            f"{name} {PARTITIONS if partitions == '6' else partitions} {hours}\n" for name, partitions, hours in hot
        ),
        "kafka-init.sh": change(
            change(
                local("kafka-init.sh"),
                "--bootstrap-server kafka:9092",
                f"--bootstrap-server {','.join(addresses(fleet, 'kafka', 9092))}",
            ),
            "--replication-factor 1",
            "--replication-factor 3",
        ),
        # The administrator of RDS may not turn the log off, and needs this
        # variable for something else: see control.compose.yaml.
        "postgres-init.sh": re.sub(r"(?m)^export PGOPTIONS=.*\n", "", local("postgres-init.sh")),
    }


def run(fleet):
    """run.json, from which the load tool learns where everything is. It refuses
    names that it does not know: see test/load/site/site.go."""
    urls = {s: [f"http://{a}" for a in addresses(fleet, "app", 9100 + n)] for s, n in PORTS.items()}
    urls["gateway"] = [f"http://{a}" for a in addresses(fleet, "app", 9901)]
    urls["cassandra"] = [f"http://{a}" for a in addresses(fleet, "cassandra", 7072)]
    urls["kafka"] = [f"http://{a}" for a in addresses(fleet, "kafka", 7072)]
    urls["livekit"] = [f"http://{a}" for a in addresses(fleet, "media", 6789)]
    urls["coturn"] = [f"http://{a}" for a in addresses(fleet, "media", 9641)]
    postgres, redis = fleet["postgres"], fleet["redis"]
    return {
        "run_id": fleet["run_id"],
        "profile": fleet["profile"],
        "gateways": [f"http://{a}" for a in addresses(fleet, "app", 8080)],
        "otp": urls["user"],
        "admin": {
            **urls,
            "redis": [{"addr": f"{redis['host']}:{redis['port']}", "tls": True}],
            "postgres": [
                {
                    "addr": f"{postgres['host']}:{postgres['port']}",
                    "tls": True,
                    "user": "load_monitor",
                    "name": "postgres",
                }
            ],
        },
        "workers": [
            {"id": w["name"], "url": f"http://{w['ip']}:7070", "role": w["plays"]} for w in of_role(fleet, "worker")
        ],
        "agents": [
            {"host": h["name"], "role": h["role"], "cluster": h["cluster"], "url": f"http://{h['ip']}:7071"}
            for h in everything(fleet)
        ],
        "monitor": "http://127.0.0.1:7072",
        "prometheus": "http://127.0.0.1:9090",
        "calls": {"relay": "both", "video": True},
        "accounts_per_second": 200,
        "catch_up_per_second": 500,
    }


def prometheus(fleet):
    """The rules of the load monitor need these names of jobs and labels: see
    test/load/monitor/rules.go. The alerts and the dashboard of the local setup
    know our services by the label "service"."""

    def target(host, port, **more):
        return {"targets": [f"{host['ip']}:{port}"], "labels": {"host": host["name"], "cluster": host["cluster"], **more}}

    def job(name, role, port):
        return {"job_name": name, "static_configs": [target(h, port) for h in of_role(fleet, role)]}

    services = [target(h, 9100 + n, service=s) for s, n in PORTS.items() for h in of_role(fleet, "app")]
    agents = [target(h, 7071, role=h["role"]) for h in everything(fleet)]
    return {
        "global": {"scrape_interval": "10s", "evaluation_interval": "10s"},
        "rule_files": ["/etc/prometheus/alerts.yaml"],
        "scrape_configs": [
            {"job_name": "services", "static_configs": services},
            {**job("gateway", "app", 9901), "metrics_path": "/stats/prometheus"},
            job("cassandra", "cassandra", 7072),
            job("kafka", "kafka", 7072),
            job("zookeeper", "kafka", 7073),
            job("livekit", "media", 6789),
            job("coturn", "media", 9641),
            {"job_name": "agents", "static_configs": agents},
            # No labels: its numbers are about Redis, PostgreSQL and the other
            # machines, and those already say which one.
            {"job_name": "monitor", "static_configs": [{"targets": ["127.0.0.1:7072"]}]},
        ],
    }


def env(**values):
    for name, value in values.items():
        if str(value) == "" or any(c in str(value) for c in "\n'\"$#\\"):
            raise ValueError(f"{name}: {value!r} is empty or needs quotes")
    return "".join(f"{name}={value}\n" for name, value in values.items())


ROLES = {f.__name__: f for f in (app, cassandra, kafka, media, worker, control)}


def render(fleet, name, folder):
    """All files of one machine."""

    def local(file):
        with open(os.path.join(folder, file), encoding="utf-8") as f:
            return f.read()

    host = next((h for h in fleet["hosts"] if h["name"] == name), None)
    if host is None:
        raise ValueError(f"{name} is not in the fleet")
    return ROLES[host["role"]](fleet, host, local)


def main(fleet_file, name, folder, output):
    with open(fleet_file, encoding="utf-8") as f:
        fleet = json.load(f)
    os.makedirs(output, exist_ok=True)
    for file, text in render(fleet, name, folder).items():
        with open(os.path.join(output, file), "w", encoding="utf-8") as f:
            f.write(text)


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    main(*sys.argv[1:])
