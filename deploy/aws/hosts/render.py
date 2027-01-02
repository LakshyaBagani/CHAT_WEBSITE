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
PARTITIONS = 24  # of the topics that have 6 locally, or 2 for each Chat server if that is more
KEEP_BYTES = 1610612736  # of each of 24 partitions, see kafka.compose.yaml
MOST_VCPUS = 300  # of all machines of a run. The owner has set it, and nothing may raise it
FEWEST_BOOKIES = 5  # of 4, one that is away and one that starts again would stop all writing
# Seconds between two packings of old logs on bookie 1, and how much more on each next one.
# They start together, and a write needs 2 of 3 bookies: one that packs alone holds up nobody.
PACK_EVERY, PACK_APART = 3300, 300
BUDGET_FILE = "/var/lib/load/budget.json"
BOOKKEEPER = "/bookkeeper"  # where its cluster is in ZooKeeper

# The memory of the four large programs of an app server in MB, calculated from an hour on
# one machine, with 30% in reserve: a user needs 86 KB in the gateway and 165 KB in
# Connection, and the bridge 231 MB and 1.55 for each message a second. Chat gets the rest,
# because it then collects garbage less often. 0.5 GB or more of the 7.6 GB stay for the system.
MEMORY = {
    "bk300": {"gateway": 600, "connection": 1050, "bridge": 1000, "chat": 3500},
    "bk200": {"gateway": 1100, "connection": 2000, "bridge": 1100, "chat": 2200},
}


def memory(fleet):
    """What each container may take, and where Go begins to clean up more often."""
    sizes = MEMORY[fleet["profile"]]
    return {
        **{f"{name.upper()}_MEMORY": f"{mb}m" for name, mb in sizes.items()},
        **{f"{name.upper()}_GO_MEMORY": f"{mb * 86 // 100}MiB" for name, mb in sizes.items() if name in ("connection", "chat")},
    }


def caps_of(fleet):
    """What the parts take at most. There is no default: somebody has measured it, or
    there is no run."""
    caps, names = fleet.get("caps") or {}, ("server_users", "worker_users", "worker_sends", "worker_calls")
    if set(caps) != set(names) or not all(caps[name] > 0 for name in names):
        raise ValueError(f"fleet.json does not say what the servers and workers take: caps needs {', '.join(names)}")
    return caps


def change(text, old, new, times=1):
    found = text.count(old)
    if found != times:
        raise ValueError(f"expected {times} x {old!r} and found {found}: the local file has changed")
    return text.replace(old, new)


def of_role(fleet, role):
    return sorted((h for h in fleet["hosts"] if h["role"] == role), key=lambda h: h["number"])


def addresses(fleet, role, port):
    return [f"{h['ip']}:{port}" for h in of_role(fleet, role)]


def reach(fleet, role, port):
    return [f"http://{a}" for a in addresses(fleet, role, port)]


def everything(fleet):
    return [h for role in ROLES for h in sorted(of_role(fleet, role), key=lambda h: h["cluster"])]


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
    servers, shards, media_servers = of_role(fleet, "app"), fleet["shards"], of_role(fleet, "media")
    at = servers.index(host)
    threads = fleet.get("chat_threads")
    return {
        "host.env": env(
            HOST_NUMBER=host["number"],
            HOST_IP=host["ip"],
            KAFKA_BROKERS=",".join(addresses(fleet, "kafka", 9092)),
            ZOOKEEPER_SERVERS=",".join(addresses(fleet, "kafka", 2181)),
            BK_METADATA_URI=metadata(fleet),
            BK_NAMESPACE=fleet["run_id"],
            POSTGRES_ADDR="{host}:{port}".format(**fleet["postgres"]),
            REDIS_ADDR="{host}:{port}".format(**fleet["redis"]),
            CHAT_SHARDS=",".join(shards[s] for s in candidates(len(servers), len(shards))[at]),
            CHAT_KEEP_HISTORY="true" if fleet["keep_history"] else "false",
            CHAT_LANES="true" if fleet["chat_lanes"] else "false",
            CONN_MAX=caps_of(fleet)["server_users"],
            MEDIA_IP=media_servers[at % len(media_servers)]["ip"],
            MEDIA_BUCKET_HOST=f"{fleet['media_bucket']}.s3.{fleet['region']}.amazonaws.com",
            AWS_REGION=fleet["region"],
            **memory(fleet),
            **({"CHAT_THREADS": threads} if threads else {}),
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


def placement(fleet):
    """Where all machines must be: in one zone. All of them must say the same."""
    place = fleet["placement"]
    elsewhere = [h["name"] for h in everything(fleet) if (h["zone"], h["zone_id"]) != (place["zone"], place["zone_id"])]
    if place["mode"] != "single_az" or not place["zone_id"] or elsewhere:
        raise ValueError(f"not in the one zone {place}: {elsewhere}")
    return place


def metadata(fleet):
    return f"zk+hierarchical://{';'.join(addresses(fleet, 'kafka', 2181))}{BOOKKEEPER}/ledgers"


def bookie_conf(fleet, ip, number=1):
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "bookkeeper", "bookie.conf"), encoding="utf-8") as f:
        text = f.read()
    text = change(text, "minorCompactionInterval=3600\n", f"minorCompactionInterval={PACK_EVERY + PACK_APART * (number - 1)}\n")
    return text + f"\nadvertisedAddress={ip}\nmetadataServiceUri={metadata(fleet)}\n"


def bookie(fleet, host, _):
    """One bookie. Every entry has a copy on 3 of them."""
    if len(of_role(fleet, "bookie")) < FEWEST_BOOKIES:
        raise ValueError(f"there are {len(of_role(fleet, 'bookie'))} bookies, and at least {FEWEST_BOOKIES} are needed")
    return {"bookie.conf": bookie_conf(fleet, host["ip"], host["number"])}


def partitions_of(fleet):
    """Each Chat server needs work from each topic."""
    return max(PARTITIONS, 2 * len(of_role(fleet, "app")))


def kafka(fleet, host, _):
    brokers = of_role(fleet, "kafka")
    return {
        "host.env": env(
            HOST_NUMBER=host["number"],
            HOST_IP=host["ip"],
            KAFKA_VOTERS=",".join(f"{b['number']}@{b['ip']}:9093" for b in brokers),
            **({"KAFKA_KEEP_BYTES": KEEP_BYTES * PARTITIONS // partitions_of(fleet)} if partitions_of(fleet) != PARTITIONS else {}),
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
        "budget.json": json.dumps(budget(fleet, json.loads(local("prices.json"))), indent=2) + "\n",
        "host.env": env(
            ZOOKEEPER_SERVERS=",".join(addresses(fleet, "kafka", 2181)),
            POSTGRES_HOST=fleet["postgres"]["host"],
            POSTGRES_ADDR="{host}:{port}".format(**fleet["postgres"]),
            REDIS_ADDR="{host}:{port}".format(**fleet["redis"]),
            RING=" ".join(fleet["shards"]),
            ZOOKEEPER_FIRST=addresses(fleet, "kafka", 2181)[0],
            BK_METADATA_URI=metadata(fleet),
            BK_NAMESPACE=fleet["run_id"],
        ),
        # The shell of BookKeeper reads it only to find ZooKeeper.
        "bookie.conf": bookie_conf(fleet, "127.0.0.1"),
        "run.json": json.dumps(run(fleet), indent=2) + "\n",
        "prometheus.yaml": json.dumps(prometheus(fleet), indent=2) + "\n",  # JSON is YAML too
        "topics.txt": "".join(
            f"{name} {partitions_of(fleet) if partitions == '6' else partitions} {hours}\n" for name, partitions, hours in hot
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
    urls = {s: reach(fleet, "app", 9100 + n) for s, n in PORTS.items()}
    urls["gateway"] = reach(fleet, "app", 9901)
    urls["bookie"] = reach(fleet, "bookie", 8000)
    urls["kafka"] = reach(fleet, "kafka", 7072)
    urls["livekit"] = reach(fleet, "media", 6789)
    urls["coturn"] = reach(fleet, "media", 9641)
    postgres, redis = fleet["postgres"], fleet["redis"]
    return {
        "run_id": fleet["run_id"],
        "profile": fleet["profile"],
        "keep_history": fleet["keep_history"],
        "placement": placement(fleet),
        "gateways": reach(fleet, "app", 8080),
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
            # Each of them has people who write and people who call.
            {"id": w["name"], "url": f"http://{w['ip']}:7070", "role": "media"} for w in of_role(fleet, "worker")
        ],
        "agents": [
            {"host": h["name"], "role": h["role"], "cluster": h["cluster"], "url": f"http://{h['ip']}:7071", "zone_id": h["zone_id"]}
            for h in everything(fleet)
        ],
        "monitor": "http://127.0.0.1:7072",
        "prometheus": "http://127.0.0.1:9090",
        "calls": {"relay": "both", "video": True},
        "accounts_per_second": 200,
        "catch_up_per_second": 500,
        "caps": {**caps_of(fleet), "budget": BUDGET_FILE},
        "repair": {"region": fleet["region"], "tag": fleet["run_id"], **fleet["repair"]},
    }


def budget(fleet, prices):
    """What the run costs, for test/load/budget: with tax, from prices.json and the
    machines that Terraform has counted."""
    known, given = prices[fleet["profile"]], fleet["budget"]
    approval = given["approval"]
    lines, tax = prices["lines"], 1 + prices["tax"]["percent"] / 100
    unknown = set(given["bill"]) - {line["id"] for line in lines}
    if unknown:
        raise ValueError(f"prices.json has no price for {sorted(unknown)}")
    hourly, started, estimates = 0, 0, {}
    for line in lines:
        if line["counted"] == "fleet":
            usd = given["bill"].get(line["id"], 0) * line["price"]
            hourly += usd / 720 if line["per"] == "month" else usd
            started += usd if line["per"] == "started-hour" else 0
        else:
            what = line.get("by", "once")
            estimates[what] = estimates.get(what, 0) + line["quantity"][fleet["profile"]] * line["price"]
    use = known["use"]

    def each(what, amount):
        """The price of one of what. Without lines that grow with it, it costs nothing more."""
        return round(estimates.get(what, 0) * tax / amount, 6)

    return {
        "currency": prices["currency"],
        "taken": prices["checked"] + "T00:00:00Z",
        "began": given["began"],
        "hourly": round(hourly * tax, 6),
        # The last started hour of the cache is billed as a whole one.
        "once": round(given["spent"] + (started + estimates["once"]) * tax, 6),
        "per_million_messages": each("messages", use["messages"] / 1e6),
        "per_million_copies": 0,  # their traffic stays in one zone, or is in that of the messages; the evidence is counted in bytes
        "per_gb": each("evidence", use["evidence_gb"]),
        "per_gb_files": each("files", use["files_gb"]),
        # What is reserved until the switch deletes everything, and the time that this takes.
        "after": int(approval["guaranteed_cleanup_reserve_seconds"] + prices["hours_to_delete"] * 3600) * 10**9,
        "approval": approval,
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
            {"job_name": "gateway", "static_configs": [target(h, 9901) for h in of_role(fleet, "app")], "metrics_path": "/stats/prometheus"},
            job("bookie", "bookie", 8000),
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


ROLES = {f.__name__: f for f in (app, bookie, kafka, media, worker, control)}


def render(fleet, name, local):
    """All files of one machine. local gives the text of a file of the local setup."""
    if fleet["vcpus"] > MOST_VCPUS:
        raise ValueError(f"the fleet has {fleet['vcpus']} vCPUs, and the most for a run is {MOST_VCPUS}")
    host = next((h for h in fleet["hosts"] if h["name"] == name), None)
    if host is None:
        raise ValueError(f"{name} is not in the fleet")
    return ROLES[host["role"]](fleet, host, local)


def main(fleet_file, name, folder, output):
    with open(fleet_file, encoding="utf-8") as f:
        fleet = json.load(f)
    os.makedirs(output, exist_ok=True)

    def local(file):
        with open(os.path.join(folder, file), encoding="utf-8") as f:
            return f.read()

    for file, text in render(fleet, name, local).items():
        with open(os.path.join(output, file), "w", encoding="utf-8") as f:
            f.write(text)


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    main(*sys.argv[1:])
