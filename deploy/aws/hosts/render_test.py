"""Run with: python3 -m unittest discover -s hosts -p '*_test.py'"""

import collections
import itertools
import json
import os
import random
import re
import subprocess
import unittest

import render

HERE = os.path.dirname(os.path.abspath(__file__))
DEPLOY = os.path.join(HERE, "..", "..")
LOCAL = {
    "envoy.yaml": "envoy/envoy.yaml",
    "livekit.yaml": "livekit/livekit.yaml",
    "topics.txt": "kafka/topics.txt",
    "kafka-init.sh": "kafka/init.sh",
    "postgres-init.sh": "postgres/init.sh",
    "prices.json": "aws/prices.json",
}


def local(name):
    with open(os.path.join(DEPLOY, LOCAL[name]), encoding="utf-8") as f:
        return f.read()


PRICES = json.loads(local("prices.json"))


def fleet(profile="bk300", **more):
    """As stack/fleet.tf makes it. Its machines are counted in prices.json, and
    stack.tftest.hcl compares the two."""
    bill = {line["id"]: line["quantity"][profile] for line in PRICES["lines"] if line["counted"] == "fleet"}
    place = {"zone": "ap-south-1a", "zone_id": "fixture-A"}
    machines = []
    for role, kind, cluster, first, start in (
        ("app", "c7g.xlarge", "app", 1, "10.0.1.11"),
        ("bookie", "r7g.xlarge", "bookie", 1, "10.0.1.61"),
        ("kafka", "m7g.2xlarge", "kafka", 1, "10.0.1.71"),
        ("media", "c7g.xlarge", "media", 1, "10.0.2.11"),
        ("worker", "c7g.xlarge", "workers", 0, "10.0.2.50"),
        ("control", "m7g.xlarge", "control", 1, "10.0.0.10"),
    ):
        net, at = start.rsplit(".", 1)
        machines += [
            {"name": f"{role}-{first + i}" if role != "control" else role, "role": role, "cluster": cluster, "number": first + i,
             "ip": f"{net}.{int(at) + i}", "disks": [], **place}
            for i in range(bill[f"{role}/{kind}"])
        ]  # fmt: skip
    random.Random(1).shuffle(machines)  # the order of the file must not matter
    approval = {**PRICES[profile]["approval"], "approved_max_cost_usd": 80, "approved_max_runtime_seconds": 18000, "cleanup_cost_reserve_usd": 5}
    return json.loads(json.dumps({
        "run_id": "r12261530",
        "profile": profile,
        "vcpus": {"bk300": 300, "bk200": 200}[profile],
        "region": "ap-south-1",
        "test_range": "10.0.2.0/24",
        "shards": [f"s{i}" for i in range(bill["app/c7g.xlarge"])],
        "hosts": machines,
        "postgres": {"host": "db.example", "port": 5432},
        "redis": {"host": "redis.example", "port": 6379},
        "media_bucket": "files-abc",
        "caps": {"server_users": {"bk300": 4700, "bk200": 9000}[profile], "worker_users": 20600, "worker_sends": 1100, "worker_calls": 210},
        "keep_history": False, "chat_lanes": False, "chat_threads": None,
        "placement": {"mode": "single_az", **place},
        "budget": {"began": "2026-12-30T10:00:00Z", "spent": 0, "bill": bill, "approval": approval},
        "repair": {
            "documents": {name: {"name": f"chat-load-r12261530-{name}", "version": "1"} for name in ("diagnose", "restart")},
            "services": {"app": ["chat", "bridge"], "bookie": ["bookie"], "kafka": ["kafka", "zookeeper"]},
        },
        **more,
    }))  # fmt: skip


def files(f, name):
    return render.render(f, name, lambda file: local(file))


def settings(text):
    return dict(line.split("=", 1) for line in text.splitlines())


def read(name):
    with open(os.path.join(HERE, name), encoding="utf-8") as f:
        return f.read()


ZOOKEEPER = {
    "bk300": "10.0.1.71:2181;10.0.1.72:2181;10.0.1.73:2181;10.0.1.74:2181;10.0.1.75:2181",
    "bk200": "10.0.1.71:2181;10.0.1.72:2181;10.0.1.73:2181",
}


class Shards(unittest.TestCase):
    sizes = [(s, k) for s in range(3, 46) if s != 5 for k in range((s + 1) // 2, s + 1)]

    def test_three_candidates_for_each_shard(self):
        for servers, shards in self.sizes:
            with self.subTest(servers=servers, shards=shards):
                lists = render.candidates(servers, shards)
                self.assertEqual(len(lists), servers)
                self.assertTrue(all(lists), "a server without a shard would get the default shards")
                for shard in range(shards):
                    self.assertEqual(sum(shard in mine for mine in lists), 3)

    def test_groups(self):
        self.assertEqual(render.candidates(6, 6), [[0, 1, 2]] * 3 + [[3, 4, 5]] * 3)
        self.assertEqual(render.candidates(10, 10)[6:], [[6, 8, 9], [6, 7, 9], [6, 7, 8], [7, 8, 9]])

    def test_every_server_of_both_fleets_has_work(self):
        for profile, servers in (("bk300", 44), ("bk200", 23)):
            f = fleet(profile)
            lists = [settings(files(f, f"app-{i}")["host.env"])["CHAT_SHARDS"].split(",") for i in range(1, servers + 1)]
            self.assertEqual(collections.Counter(itertools.chain(*lists)), {f"s{i}": 3 for i in range(servers)})
            self.assertTrue(all(len(mine) == 3 for mine in lists), lists)

    def test_masters_always_even_out(self):
        # A server takes a shard if its master has at least 2 more. Whoever wins the
        # elections, this must not end while one server has two shards. Groups do
        # not touch each other, so those of 3 and 4 servers stand for all sizes.
        for servers, shards in [(3, 2), (3, 3), (4, 2), (4, 3), (4, 4), (6, 6)]:
            lists = render.candidates(servers, shards)
            who = [[s for s in range(servers) if k in lists[s]] for k in range(shards)]
            for masters in itertools.product(*who):
                has = [masters.count(s) for s in range(servers)]
                moves = [(k, s) for k in range(shards) for s in who[k] if has[s] + 1 < has[masters[k]]]
                self.assertTrue(moves or max(has) == 1, f"{servers} servers, {shards} shards: {masters}")

    def test_refuses_sizes_that_do_not_fit(self):
        for servers, shards in [(2, 2), (5, 5), (6, 7), (7, 3), (3, 0)]:
            with self.subTest(servers=servers, shards=shards), self.assertRaises(ValueError):
                render.candidates(servers, shards)


class Gateway(unittest.TestCase):
    def test_raises_the_login_limit_for_the_workers_only(self):
        workers = ["10.0.2.50", "10.0.2.51"]
        text = render.gateway(local("envoy.yaml"), workers)
        limits = re.findall(
            r"- entries: \[\{ key: remote_address(?:, value: (\S+))? \}\]\n\s+token_bucket: \{ max_tokens: (\d+)", text
        )
        self.assertEqual(limits, [("10.0.2.50", "1000"), ("10.0.2.51", "1000"), ("", "5")])

    def test_changes_nothing_else(self):
        original, text = local("envoy.yaml").splitlines(), render.gateway(local("envoy.yaml"), ["10.0.2.50"]).splitlines()
        added = [line for line in text if line not in original]
        removed = [line for line in original if line not in text]
        self.assertEqual(len(removed), 6)
        self.assertTrue(all("port_value: 8080" in line for line in removed), removed)
        self.assertEqual(len(added), 6 + 3)
        self.assertEqual(len(text), len(original) + 3)

    def test_notices_when_the_local_file_has_changed(self):
        text = local("envoy.yaml")
        for old, new in [("address: call,", "address: calls,"), ("- entries: [{ key: remote_address }]", "- entries: []")]:
            with self.subTest(old=old), self.assertRaises((ValueError, StopIteration)):
                render.gateway(text.replace(old, new), ["10.0.2.50"])


class AppServer(unittest.TestCase):
    def test_settings(self):
        for profile, users in (("bk300", "4700"), ("bk200", "9000")):
            with self.subTest(profile):
                got = settings(files(fleet(profile), "app-2")["host.env"])
                self.assertEqual(got["BK_METADATA_URI"], f"zk+hierarchical://{ZOOKEEPER[profile]}/bookkeeper/ledgers")
                self.assertEqual(got["ZOOKEEPER_SERVERS"], ZOOKEEPER[profile].replace(";", ","))
                self.assertEqual((got["BK_NAMESPACE"], got["CONN_MAX"], got["MEDIA_IP"]), ("r12261530", users, "10.0.2.12"))
                self.assertRegex(got["BK_NAMESPACE"], "^[a-z0-9][a-z0-9-]{0,63}$")
                # Nothing that nobody has asked for is on.
                self.assertEqual((got["CHAT_KEEP_HISTORY"], got["CHAT_LANES"]), ("false", "false"))
                self.assertNotIn("CHAT_THREADS", got)

    def test_switches(self):
        got = settings(files(fleet(chat_threads=4, chat_lanes=True, keep_history=True), "app-1")["host.env"])
        self.assertEqual((got["CHAT_THREADS"], got["CHAT_LANES"], got["CHAT_KEEP_HISTORY"]), ("4", "true", "true"))

    def test_the_containers_get_what_they_need(self):
        from_boot = {"SERVICES_TAG"} | {name for name in re.findall(r"^(\w+_IMAGE)=", read("../images.sh"), re.MULTILINE)}  # images.env
        secrets = read("../stack/secrets.tf")
        for role, name in (("app", "app-1"), ("control", "control"), ("kafka", "kafka-1"), ("media", "media-1"), ("bookie", "bookie-1")):
            text = read(f"{role}.compose.yaml")
            got = settings(files(fleet(), name).get("host.env", ""))
            needed = {n for n in set(re.findall(r"\$\{(\w+):\?", text)) - set(got) - from_boot if not re.search(rf"\b{n}\s+=", secrets)}
            self.assertFalse(needed, role)

    def test_the_memory_is_enough_for_all_limits(self):
        text = read("app.compose.yaml")
        small = [int(m) for m in re.findall(r"mem_limit: (\d+)m\n", text)]
        large = re.findall(r"mem_limit: \$\{(\w+):\?\}\n", text)
        self.assertEqual(len(small) + len(large), 2 + len(render.PORTS))  # the gateway and the bridge too
        for profile in render.MEMORY:
            got = settings(files(fleet(profile), "app-1")["host.env"])
            self.assertEqual({name for name in got if name.endswith("_MEMORY") and "_GO_" not in name}, set(large))
            self.assertLessEqual(sum(small) + sum(int(got[name][:-1]) for name in large), 7.1 * 1024)
            # Go must notice its limit before the container is killed.
            for name in ("CONNECTION", "CHAT"):
                self.assertLess(int(got[f"{name}_GO_MEMORY"][:-3]), int(got[f"{name}_MEMORY"][:-1]))
            # What a user needs, with 30% in reserve.
            for name, kilobytes in (("GATEWAY", 86), ("CONNECTION", 165)):
                self.assertLess(int(got["CONN_MAX"]) * kilobytes / 1024 * 1.3, int(got[f"{name}_MEMORY"][:-1]))
            heap, direct = (int(re.search(rf"{name}: (\d+)m\n", text)[1]) for name in ("HEAP", "DIRECT"))
            self.assertLess(heap + direct + 200, int(got["BRIDGE_MEMORY"][:-1]))  # Java itself needs about 180
        for go, container in re.findall(r"GOMEMLIMIT: (\d+)MiB\n(?:    volumes: .*\n)?    mem_limit: (\d+)m\n", text):
            self.assertLess(int(go), int(container))

    def test_ports_are_those_of_the_compose_file(self):
        text = read("app.compose.yaml")
        found = re.findall(r"SERVICE_NAME: (\w+)[^\0]*?HTTP_ADDR: :(\d+)\s+GRPC_ADDR: :(\d+)\s+ADMIN_ADDR: :(\d+)", text)
        want = {(s, str(8000 + n), str(9000 + n), str(9100 + n)) for s, n in render.PORTS.items()}
        self.assertEqual(set(found), want)
        # Every address inside the machine is the gRPC port of the named service.
        for name, port in re.findall(r"(\w+)_ADDR: dns:///127\.0\.0\.1:(\d+)", text):
            self.assertEqual(int(port), 9000 + render.PORTS[name.lower()], name)


class Bookie(unittest.TestCase):
    def test_settings(self):
        ours = read("bookkeeper/bookie.conf")
        got = files(fleet(), "bookie-2")
        self.assertEqual(list(got), ["bookie.conf"])
        interval = re.compile(r"(?<=\nminorCompactionInterval=)\d+")  # the only line that is another one on each bookie
        self.assertTrue(interval.sub("", got["bookie.conf"]).startswith(interval.sub("", ours)))
        names = [line.split("=")[0] for line in got["bookie.conf"].splitlines() if line and not line.startswith("#")]
        self.assertEqual(len(names), len(set(names)), "a setting is there twice")
        self.assertIn("\nadvertisedAddress=10.0.1.62\n", got["bookie.conf"])
        self.assertIn(f"\nmetadataServiceUri=zk+hierarchical://{ZOOKEEPER['bk300']}/bookkeeper/ledgers\n", got["bookie.conf"])
        # The load test ends before a bookie stops to take entries.
        self.assertGreater(float(re.search(r"^diskUsageThreshold=(.*)$", ours, re.MULTILINE)[1]), 0.8)

    def test_no_two_bookies_pack_their_old_logs_together(self):
        """They start together and count from there. Several at once slow every write down."""
        setting = re.compile(r"^minorCompactionInterval=(\d+)$", re.MULTILINE)
        for profile in ("bk300", "bk200"):
            hosts = [h["name"] for h in fleet(profile)["hosts"] if h["role"] == "bookie"]
            self.assertGreaterEqual(len(hosts), render.FEWEST_BOOKIES)
            every = [int(setting.findall(files(fleet(profile), name)["bookie.conf"])[0]) for name in hosts]
            self.assertEqual(len(set(every)), len(hosts), every)
            self.assertGreaterEqual(min(every), 3000)  # more often packs logs that would be empty soon
        local = re.findall(r'PACK_EVERY: "(\d+)"', read("../../compose.yaml"))
        self.assertEqual(len(set(local)), len(re.findall(r"^  bookie-\d:", read("../../compose.yaml"), re.MULTILINE)), local)
        # run.sh puts PACK_EVERY in the place of this line.
        self.assertEqual(len(setting.findall(read("../../bookkeeper/bookie.conf"))), 1)

    def test_bookies_write_in_small_steps(self):
        """Big steps make new entries wait. The local bookies must do the same as those on AWS."""
        for conf in ("bookkeeper/bookie.conf", "../../bookkeeper/bookie.conf"):
            for line in ("skipListSizeLimit=8388608", "flushEntrylogBytes=16777216"):
                self.assertIn(f"\n{line}\n", read(conf))
            # Only another kind of storage reads these, DbLedgerStorage.
            self.assertNotIn("dbStorage_", read(conf))

    def test_nothing_that_protects_messages_is_off(self):
        """An entry is on the disks of 2 of its 3 bookies before anybody is told so."""
        for line in ("journalSyncData=true", "journalWriteData=true"):
            self.assertIn(f"\n{line}\n", read("bookkeeper/bookie.conf"))
        for line in ('BK_ENSEMBLE: "3"', 'BK_WRITE_QUORUM: "3"', 'BK_ACK_QUORUM: "2"'):
            self.assertIn(f"      {line}\n", read("app.compose.yaml"))


class Kafka(unittest.TestCase):
    def test_settings(self):
        got = settings(files(fleet(), "kafka-4")["host.env"])
        self.assertEqual(got["KAFKA_VOTERS"], ",".join(f"{i}@10.0.1.{70 + i}:9093" for i in range(1, 6)))
        self.assertEqual(got["ZOOKEEPER_ENSEMBLE"], " ".join(f"server.{i}=10.0.1.{70 + i}:2888:3888;2181" for i in range(1, 6)))
        self.assertEqual((got["HOST_NUMBER"], got["HOST_IP"]), ("4", "10.0.1.74"))

    def test_every_chat_server_gets_work_and_the_disk_stays_as_it_is(self):
        for profile, partitions in (("bk300", 88), ("bk200", 46)):
            topics = {line.split()[0]: line.split()[1] for line in files(fleet(profile), "control")["topics.txt"].splitlines()}
            self.assertEqual(topics["chat.copies"], str(partitions))
            self.assertEqual(settings(files(fleet(profile), "kafka-1")["host.env"])["KAFKA_KEEP_BYTES"], str(1610612736 * 24 // partitions))
        self.assertIn(f"${{KAFKA_KEEP_BYTES:-{render.KEEP_BYTES}}}", read("kafka.compose.yaml"))


class Control(unittest.TestCase):
    def test_run_json(self):
        for profile, servers, brokers in (("bk300", 44, 5), ("bk200", 23, 3)):
            with self.subTest(profile):
                f = fleet(profile)
                got = json.loads(files(f, "control")["run.json"])
                self.assertEqual(
                    list(got),
                    ["run_id", "profile", "keep_history", "placement", "gateways", "otp", "admin", "workers", "agents", "monitor", "prometheus",
                     "calls", "accounts_per_second", "catch_up_per_second", "caps", "repair"],
                )  # fmt: skip
                self.assertEqual(got["profile"], profile)
                self.assertEqual(got["gateways"], [f"http://10.0.1.{11 + i}:8080" for i in range(servers)])
                self.assertEqual(got["otp"], [f"http://10.0.1.{11 + i}:9106" for i in range(servers)])
                # Each worker writes and calls.
                self.assertEqual(got["workers"], [{"id": f"worker-{i}", "url": f"http://10.0.2.{50 + i}:7070", "role": "media"} for i in range(10)])
                self.assertEqual(got["agents"][0], {"host": "app-1", "role": "app", "cluster": "app", "url": "http://10.0.1.11:7071", "zone_id": "fixture-A"})
                self.assertEqual(len({a["url"] for a in got["agents"]}), len(f["hosts"]))
                admin = got["admin"]
                self.assertEqual({name: len(admin[name]) for name in ("chat", "connection", "user", "gateway", "bookie", "kafka", "livekit", "coturn")},
                                 {"chat": servers, "connection": servers, "user": servers, "gateway": servers, "bookie": 6, "kafka": brokers, "livekit": 4, "coturn": 4})  # fmt: skip
                self.assertEqual((admin["chat"][0], admin["call"][5], admin["gateway"][0], admin["bookie"][5]),
                                 ("http://10.0.1.11:9101", "http://10.0.1.16:9111", "http://10.0.1.11:9901", "http://10.0.1.66:8000"))  # fmt: skip
                self.assertEqual(admin["redis"], [{"addr": "redis.example:6379", "tls": True}])
                self.assertEqual(admin["postgres"], [{"addr": "db.example:5432", "tls": True, "user": "load_monitor", "name": "postgres"}])
                self.assertEqual((got["monitor"], got["prometheus"]), ("http://127.0.0.1:7072", "http://127.0.0.1:9090"))
                self.assertEqual(got["calls"], {"relay": "both", "video": True})
                self.assertEqual((got["accounts_per_second"], got["catch_up_per_second"]), (200, 500))
                self.assertEqual(got["placement"], f["placement"])
                self.assertEqual(got["caps"], {**f["caps"], "budget": "/var/lib/load/budget.json"})
                self.assertEqual(got["repair"], {"region": "ap-south-1", "tag": "r12261530", **f["repair"]})

    def test_it_finds_bookkeeper(self):
        got = files(fleet(), "control")
        self.assertEqual(settings(got["host.env"])["ZOOKEEPER_FIRST"], "10.0.1.71:2181")
        # The list of shards is written where the Chat servers read it.
        app = settings(files(fleet(), "app-1")["host.env"])
        for name in ("BK_METADATA_URI", "BK_NAMESPACE", "ZOOKEEPER_SERVERS"):
            self.assertEqual(settings(got["host.env"])[name], app[name])
        self.assertIn(f"\nmetadataServiceUri=zk+hierarchical://{ZOOKEEPER['bk300']}/bookkeeper/ledgers\n", got["bookie.conf"])
        self.assertEqual(settings(got["host.env"])["RING"], " ".join(f"s{i}" for i in range(44)))

    def test_prometheus(self):
        got = files(fleet(), "control")
        jobs = {j["job_name"]: j for j in json.loads(got["prometheus.yaml"])["scrape_configs"]}
        targets = {name: [(t["targets"][0], t.get("labels")) for t in j["static_configs"]] for name, j in jobs.items()}
        # The load monitor asks for the first five by their names.
        self.assertEqual(
            {name: len(t) for name, t in targets.items()},
            {"services": 8 * 44, "gateway": 44, "agents": 70, "bookie": 6, "kafka": 5, "zookeeper": 5, "livekit": 4, "coturn": 4, "monitor": 1},
        )
        self.assertEqual({n: j["metrics_path"] for n, j in jobs.items() if "metrics_path" in j}, {"gateway": "/stats/prometheus"})
        self.assertIn(("10.0.1.12:9101", {"host": "app-2", "cluster": "app", "service": "chat"}), targets["services"])
        self.assertIn(("10.0.1.71:7073", {"host": "kafka-1", "cluster": "kafka"}), targets["zookeeper"])
        self.assertIn(("10.0.1.66:8000", {"host": "bookie-6", "cluster": "bookie"}), targets["bookie"])
        self.assertEqual(targets["monitor"], [("127.0.0.1:7072", None)])
        # Every machine has the same names here and in run.json.
        agents = json.loads(got["run.json"])["agents"]
        self.assertEqual(
            targets["agents"],
            [(a["url"][len("http://"):], {"host": a["host"], "cluster": a["cluster"], "role": a["role"]}) for a in agents],
        )
        clusters = {a["host"]: a["cluster"] for a in agents}
        for name, list_of in targets.items():
            for address, labels in list_of if name != "monitor" else []:
                self.assertEqual(clusters[labels["host"]], labels["cluster"], f"{name} {address}")

    def test_topics_get_more_partitions_and_copies(self):
        got = files(fleet("bk200"), "control")
        topics = {line.split()[0]: line.split()[1:] for line in got["topics.txt"].splitlines()}
        self.assertEqual(topics["chat.copies"], ["46", "72"])
        self.assertEqual(topics["notify.calls"], ["46", "1"])
        self.assertEqual(topics["failed.chat"], ["1", "336"])
        self.assertEqual({p for p, _ in topics.values()}, {"1", "46"})
        self.assertIn("--replication-factor 3 ", got["kafka-init.sh"])
        self.assertIn("--bootstrap-server 10.0.1.71:9092,10.0.1.72:9092,10.0.1.73:9092 ", got["kafka-init.sh"])

    def test_database_script_keeps_our_options(self):
        text = local("postgres-init.sh")
        with_options = text.replace("\nfor ", "\nexport PGOPTIONS='-c log_lock_waits=off'\n\nfor ", 1)
        for name, script in [("as it is", text), ("sets its own options", with_options)]:
            with self.subTest(name):
                f = fleet()
                got = render.control(f, f["hosts"][0], lambda file: script if file == "postgres-init.sh" else local(file))
                self.assertNotIn("PGOPTIONS", got["postgres-init.sh"])
                self.assertIn("CREATE DATABASE", got["postgres-init.sh"])


class Refusals(unittest.TestCase):
    def test_what_does_not_fit_together(self):
        def without(*names):
            return [h for h in fleet()["hosts"] if h["name"] not in names]

        for name, change, machine, why in [
            ("more than 300 vCPUs", lambda f: f.update(vcpus=304), "app-1", "304 vCPUs, and the most for a run is 300"),
            ("an unknown profile", lambda f: f.update(profile="bk400"), "app-1", "bk400"),
            ("four bookies", lambda f: f.update(hosts=without("bookie-5", "bookie-6")), "bookie-1", "4 bookies"),
            ("no caps", lambda f: f.pop("caps"), "app-1", "caps needs"),
            ("one of the caps is missing", lambda f: f["caps"].pop("worker_sends"), "control", "caps needs"),
            ("one of the caps is 0", lambda f: f["caps"].update(server_users=0), "app-1", "caps needs"),
            ("no id of the zone", lambda f: f["placement"].update(zone_id=None), "control", "not in the one zone"),
            ("another mode", lambda f: f["placement"].update(mode="multi_az"), "control", "not in the one zone"),
            ("a machine in another zone", lambda f: f["hosts"][-3].update(zone_id="fixture-B"), "control", "not in the one zone"),
            ("a machine with another name of the zone", lambda f: f["hosts"][9].update(zone="ap-south-1b"), "control", "not in the one zone"),
            ("a machine nobody has placed", lambda f: f["hosts"][9].pop("zone_id"), "control", "zone_id"),
            ("no approval", lambda f: f["budget"].pop("approval"), "control", "approval"),
        ]:
            f = fleet()
            change(f)
            with self.subTest(name), self.assertRaisesRegex((ValueError, KeyError), why):
                files(f, machine)


class Money(unittest.TestCase):
    def budget(self, profile="bk300"):
        return json.loads(files(fleet(profile), "control")["budget.json"])

    def test_the_repo_approves_nothing(self):
        for profile, soft in (("bk300", 100), ("bk200", 40)):
            self.assertEqual(PRICES[profile]["approval"], {"soft_budget_usd": soft, "nominal_runtime_seconds": 18000, "guaranteed_cleanup_reserve_seconds": 3600})

    def test_budget(self):
        both = lambda n: {"bk300": n, "bk200": 1000}  # noqa: E731
        prices = {**PRICES, "tax": {"percent": 10}, "checked": "2026-12-28", "lines": [
            {"id": "a", "counted": "fleet", "price": 0.5, "per": "hour"},
            {"id": "b", "counted": "fleet", "price": 0.2, "per": "started-hour"},
            {"id": "c", "counted": "fleet", "price": 0.72, "per": "month"},
            {"id": "not here", "counted": "fleet", "price": 100, "per": "hour"},
            {"id": "d", "counted": "estimate", "price": 2, "per": "run", "quantity": both(3)},
            {"id": "e", "counted": "estimate", "price": 0.01, "per": "run", "by": "messages", "quantity": both(400)},
            {"id": "f", "counted": "estimate", "price": 0.1, "per": "run", "by": "files", "quantity": both(5)},
            {"id": "g", "counted": "estimate", "price": 0.1, "per": "run", "by": "evidence", "quantity": both(40)},
        ]}  # fmt: skip
        prices["bk300"] = {**PRICES["bk300"], "use": {"messages": 200_000_000, "files_gb": 50, "evidence_gb": 20}}
        approval = fleet()["budget"]["approval"]
        given = {"began": "2026-12-30T10:00:00Z", "spent": 7, "bill": {"a": 10, "b": 2, "c": 100}, "approval": approval}
        self.assertEqual(render.budget({"profile": "bk300", "budget": given}, prices), {
            "currency": "USD", "taken": "2026-12-28T00:00:00Z", "began": "2026-12-30T10:00:00Z",
            "hourly": 6.05,  # (5 + 0.4 + 0.1) x 1.1
            "once": 14.04,  # 7 + (0.4 + 6) x 1.1
            "per_million_messages": 0.022,  # 4 x 1.1 / 200
            "per_million_copies": 0,
            "per_gb": 0.22,  # 4 x 1.1 / 20
            "per_gb_files": 0.011,  # 0.5 x 1.1 / 50
            "after": 5400 * 10**9, "approval": approval,
        })  # fmt: skip
        given["bill"]["x"] = 1
        with self.assertRaisesRegex(ValueError, "no price for"):
            render.budget({"profile": "bk300", "budget": given}, prices)

    def forecast(self, profile, load):
        """What the load tool calculates for the whole plan, if the load ends so many hours after the start."""
        b, use = self.budget(profile), PRICES[profile]["use"]
        return (b["once"] + b["hourly"] * (load + b["after"] / 3600e9) + use["messages"] / 1e6 * b["per_million_messages"]
                + use["files_gb"] * b["per_gb_files"] + use["evidence_gb"] * b["per_gb"])  # fmt: skip

    def test_the_forecast_is_that_of_cost_sh(self):
        for profile in ("bk300", "bk200"):
            said = subprocess.run([os.path.join(HERE, "..", "cost.sh"), profile, "--total"], capture_output=True, text=True, check=True, stdin=subprocess.DEVNULL)
            # cost.sh rounds 5.5 started hours up to 6; the load tool always counts one hour more.
            self.assertAlmostEqual(self.forecast(profile, 4), float(said.stdout) + 0.5 * (0.1792 + 3 * 0.013) * 1.18, delta=0.02)

    def test_a_whole_run_fits_into_the_ceiling(self):
        for profile in ("bk300", "bk200"):
            self.assertLess(self.forecast(profile, 4), PRICES[profile]["ceiling_usd"])

    def test_an_hour_stays_after_the_load(self):
        # test.sh gives the load tool the time of the deletion; it ends the load saveIn before.
        text = read("../../../test/load/cmd/load/runs.go")
        self.assertIn("const saveIn = time.Hour\n", text)
        self.assertIn("o.End = at.Add(-saveIn)", text)
        for profile in ("bk300", "bk200"):
            self.assertEqual(PRICES["hours"][profile] * 3600, PRICES[profile]["approval"]["nominal_runtime_seconds"])
            self.assertEqual(self.budget(profile)["after"], (1 + PRICES["hours_to_delete"]) * 3600e9)


class Media(unittest.TestCase):
    def test_livekit_and_coturn(self):
        got = files(fleet(), "media-2")
        self.assertIn("http://10.0.1.12:8011/internal/livekit/webhook", got["livekit.yaml"])
        self.assertIn("udp_port: 7882-7892", got["livekit.yaml"])
        self.assertIn("auto_create: false", got["livekit.yaml"])
        self.assertEqual(settings(got["host.env"])["TEST_RANGE"], "10.0.2.0-10.0.2.255")


class Env(unittest.TestCase):
    def test_refuses_what_an_env_file_cannot_hold(self):
        for value in ("", "a\nb", 'a"b', "a$b", "a#b"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                render.env(NAME=value)


if __name__ == "__main__":
    unittest.main()
