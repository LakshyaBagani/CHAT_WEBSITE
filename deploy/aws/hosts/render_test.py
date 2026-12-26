"""Run with: python3 -m unittest discover -s hosts -p '*_test.py'"""

import itertools
import json
import os
import random
import re
import unittest

import render

HERE = os.path.dirname(os.path.abspath(__file__))
DEPLOY = os.path.join(HERE, "..", "..")
LOCAL = {
    "envoy.yaml": "envoy/envoy.yaml",
    "livekit.yaml": "livekit/livekit.yaml",
    "topics.txt": "kafka/topics.txt",
    "kafka-init.sh": "kafka/init.sh",
    "keyspace.cql": "cassandra/keyspace.cql",
    "postgres-init.sh": "postgres/init.sh",
}


def local(name):
    with open(os.path.join(DEPLOY, LOCAL[name]), encoding="utf-8") as f:
        return f.read()


def fleet(servers=6, shards=6, cassandra=3, media=2, chat_workers=2, media_workers=1):
    def hosts(role, count, cluster=None, first=1, net="10.0.1", at=11, plays=None, name=None):
        return [
            {
                "name": f"{name or role}-{first + i}",
                "role": role,
                "cluster": cluster or role,
                "number": first + i,
                "plays": plays,
                "ip": f"{net}.{at + i}",
                "disks": [],
            }
            for i in range(count)
        ]

    machines = (
        hosts("app", servers)
        + hosts("cassandra", cassandra, at=61)
        + hosts("kafka", 3, at=81)
        + hosts("media", media, net="10.0.2")
        + hosts("worker", chat_workers, "workers", 0, "10.0.2", 50, "chat")
        + hosts("worker", media_workers, "workers", chat_workers, "10.0.2", 50 + chat_workers, "media")
        + hosts("control", 1, net="10.0.0", at=10)
    )
    machines[-1]["name"] = "control"
    random.Random(1).shuffle(machines)  # the order of the file must not matter
    return {
        "run_id": "r12261530",
        "profile": "pilot",
        "region": "ap-southeast-2",
        "test_range": "10.0.2.0/24",
        "shards": [f"s{i}" for i in range(shards)],
        "hosts": machines,
        "postgres": {"host": "db.example", "port": 5432},
        "redis": {"host": "redis.example", "port": 6379},
        "media_bucket": "files-abc",
    }


def files(f, name):
    folder = {"local": local}
    host = next(h for h in f["hosts"] if h["name"] == name)
    return render.ROLES[host["role"]](f, host, folder["local"])


def settings(text):
    return dict(line.split("=", 1) for line in text.splitlines())


class Shards(unittest.TestCase):
    sizes = [(s, k) for s in range(3, 41) if s != 5 for k in range((s + 1) // 2, s + 1)]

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
        f = fleet(10, 10)
        got = [settings(files(f, f"app-{i}")["host.env"])["CHAT_SHARDS"] for i in range(1, 11)]
        self.assertEqual(got, ["s0,s1,s2"] * 3 + ["s3,s4,s5"] * 3 + ["s6,s8,s9", "s6,s7,s9", "s6,s7,s8", "s7,s8,s9"])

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


class Cassandra(unittest.TestCase):
    def test_places_are_even_and_different(self):
        for nodes in (3, 6, 15):
            with self.subTest(nodes=nodes):
                owner = {}
                for at in range(nodes):
                    mine = render.tokens(nodes, at)
                    self.assertEqual(len(mine), 16)
                    owner.update({token: at for token in mine})
                places = sorted(owner)
                self.assertEqual(len(places), 16 * nodes)
                self.assertTrue(-(2**63) <= places[0] and places[-1] < 2**63)
                gaps = {b - a for a, b in zip(places, places[1:])}
                self.assertLessEqual(max(gaps) - min(gaps), 1)
                # The 3 copies of a row are on the nodes of 3 places in a row.
                around = [owner[p] for p in places + places[:2]]
                self.assertTrue(all(len(set(around[i : i + 3])) == 3 for i in range(len(places))))


class Control(unittest.TestCase):
    def test_run_json(self):
        got = json.loads(files(fleet(), "control")["run.json"])
        self.assertEqual(
            list(got),
            ["run_id", "profile", "gateways", "otp", "admin", "workers", "agents", "monitor", "prometheus", "calls",
             "accounts_per_second", "catch_up_per_second"],
        )  # fmt: skip
        self.assertEqual(got["gateways"], [f"http://10.0.1.{i}:8080" for i in range(11, 17)])
        self.assertEqual(got["otp"], [f"http://10.0.1.{i}:9106" for i in range(11, 17)])
        self.assertEqual(
            got["workers"],
            [
                {"id": "worker-0", "url": "http://10.0.2.50:7070", "role": "chat"},
                {"id": "worker-1", "url": "http://10.0.2.51:7070", "role": "chat"},
                {"id": "worker-2", "url": "http://10.0.2.52:7070", "role": "media"},
            ],
        )
        self.assertEqual(
            got["agents"][0], {"host": "app-1", "role": "app", "cluster": "app", "url": "http://10.0.1.11:7071"}
        )
        self.assertEqual(len(got["agents"]), len(fleet()["hosts"]))
        self.assertEqual(got["admin"]["chat"][0], "http://10.0.1.11:9101")
        self.assertEqual(got["admin"]["call"][5], "http://10.0.1.16:9111")
        self.assertEqual(got["admin"]["gateway"][0], "http://10.0.1.11:9901")
        self.assertEqual(got["admin"]["redis"], [{"addr": "redis.example:6379", "tls": True}])
        self.assertEqual(
            got["admin"]["postgres"],
            [{"addr": "db.example:5432", "tls": True, "user": "load_monitor", "name": "postgres"}],
        )
        self.assertEqual((got["monitor"], got["prometheus"]), ("http://127.0.0.1:7072", "http://127.0.0.1:9090"))
        self.assertEqual(got["calls"], {"relay": "both", "video": True})
        self.assertEqual((got["accounts_per_second"], got["catch_up_per_second"]), (200, 500))

    def test_prometheus(self):
        got = files(fleet(), "control")
        jobs = {j["job_name"]: j for j in json.loads(got["prometheus.yaml"])["scrape_configs"]}
        targets = {name: [(t["targets"][0], t.get("labels")) for t in j["static_configs"]] for name, j in jobs.items()}
        # The load monitor asks for the first five by their names.
        self.assertEqual(
            {name: len(t) for name, t in targets.items()},
            {"services": 48, "gateway": 6, "agents": 18, "cassandra": 3, "kafka": 3,
             "zookeeper": 3, "livekit": 2, "coturn": 2, "monitor": 1},
        )  # fmt: skip
        self.assertEqual({n: j["metrics_path"] for n, j in jobs.items() if "metrics_path" in j}, {"gateway": "/stats/prometheus"})
        self.assertIn(("10.0.1.12:9101", {"host": "app-2", "cluster": "app", "service": "chat"}), targets["services"])
        self.assertIn(("10.0.1.81:7073", {"host": "kafka-1", "cluster": "kafka"}), targets["zookeeper"])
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
        got = files(fleet(), "control")
        topics = {line.split()[0]: line.split()[1:] for line in got["topics.txt"].splitlines()}
        self.assertEqual(topics["chat.copies"], ["24", "72"])
        self.assertEqual(topics["notify.calls"], ["24", "1"])
        self.assertEqual(topics["failed.chat"], ["1", "336"])
        self.assertEqual({p for p, _ in topics.values()}, {"1", "24"})
        self.assertIn("--replication-factor 3 ", got["kafka-init.sh"])
        self.assertIn("--bootstrap-server 10.0.1.81:9092,10.0.1.82:9092,10.0.1.83:9092 ", got["kafka-init.sh"])
        self.assertIn("'datacenter1': 3}", got["keyspace.cql"])

    def test_database_script_keeps_our_options(self):
        text = local("postgres-init.sh")
        with_options = text.replace("\nfor ", "\nexport PGOPTIONS='-c log_lock_waits=off'\n\nfor ", 1)
        for name, script in [("as it is", text), ("sets its own options", with_options)]:
            with self.subTest(name):
                f = fleet()
                got = render.control(f, f["hosts"][0], lambda file: script if file == "postgres-init.sh" else local(file))
                self.assertNotIn("PGOPTIONS", got["postgres-init.sh"])
                self.assertIn("CREATE DATABASE", got["postgres-init.sh"])


class Media(unittest.TestCase):
    def test_livekit_and_coturn(self):
        got = files(fleet(), "media-2")
        self.assertIn("http://10.0.1.12:8011/internal/livekit/webhook", got["livekit.yaml"])
        self.assertIn("udp_port: 7882-7892", got["livekit.yaml"])
        self.assertIn("auto_create: false", got["livekit.yaml"])
        self.assertEqual(settings(got["host.env"])["TEST_RANGE"], "10.0.2.0-10.0.2.255")


class Settings(unittest.TestCase):
    def test_refuses_what_an_env_file_cannot_hold(self):
        for value in ("", "a\nb", 'a"b', "a$b", "a#b"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                render.env(NAME=value)

    def test_ports_are_those_of_the_compose_file(self):
        with open(os.path.join(HERE, "app.compose.yaml"), encoding="utf-8") as f:
            text = f.read()
        found = re.findall(r"SERVICE_NAME: (\w+)[^\0]*?HTTP_ADDR: :(\d+)\s+GRPC_ADDR: :(\d+)\s+ADMIN_ADDR: :(\d+)", text)
        want = {(s, str(8000 + n), str(9000 + n), str(9100 + n)) for s, n in render.PORTS.items()}
        self.assertEqual(set(found), want)
        # Every address inside the machine is the gRPC port of the named service.
        for name, port in re.findall(r"(\w+)_ADDR: dns:///127\.0\.0\.1:(\d+)", text):
            self.assertEqual(int(port), 9000 + render.PORTS[name.lower()], name)


if __name__ == "__main__":
    unittest.main()
