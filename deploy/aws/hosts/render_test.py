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
    "keyspace.cql": "cassandra/keyspace.cql",
    "postgres-init.sh": "postgres/init.sh",
    "prices.json": "aws/prices.json",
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
        "region": "ap-south-1",
        "storage_mode": "journal",
        "cassandra": {"concurrent_writes": 128, "request_threads": 256, "heap_gb": 12},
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


class StorageMode(unittest.TestCase):
    def chat(self, mode):
        f = fleet()
        f["storage_mode"] = mode
        self.assertEqual(json.loads(files(f, "control")["run.json"])["storage_mode"], mode)
        return {k: v for k, v in settings(files(f, "app-1")["host.env"]).items() if k.startswith("CHAT_") and k != "CHAT_SHARDS"}

    def test_modes(self):
        for mode, on, calls in [("today", 0, "128"), ("split", 8, "128"), ("journal", 9, "256")]:
            with self.subTest(mode):
                got = self.chat(mode)
                self.assertEqual(got.pop("CHAT_FANOUT_CALLS"), calls)
                self.assertEqual(len(got), 9)
                self.assertEqual(sorted(got.values()), ["false"] * (9 - on) + ["true"] * on)
                self.assertEqual(got["CHAT_JOURNAL"], "true" if mode == "journal" else "false")
        with self.assertRaises(KeyError):
            self.chat("yesterday")

    def test_the_container_gets_all_of_them(self):
        with open(os.path.join(HERE, "app.compose.yaml"), encoding="utf-8") as f:
            text = f.read()
        for name in self.chat("journal"):
            self.assertIn(f"      {name}: ${{{name}:?}}\n", text)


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
    def test_settings(self):
        got = settings(files(fleet(), "cassandra-2")["host.env"])
        self.assertEqual(
            (got["CASSANDRA_HEAP"], got["CASSANDRA_CONCURRENT_WRITES"], got["CASSANDRA_REQUEST_THREADS"]), ("12G", "128", "256")
        )

    def test_places_are_even_and_different(self):
        for nodes in (3, 6, 15, 18):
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
            ["run_id", "profile", "storage_mode", "gateways", "otp", "admin", "workers", "agents", "monitor", "prometheus", "calls",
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


class Axes250(unittest.TestCase):
    """The fleet of axes250 is fixed, and its load tool knows its limits and prices."""

    vcpus = {"large": 2, "xlarge": 4, "2xlarge": 8}

    def setUp(self):
        self.prices = json.loads(local("prices.json"))
        # What Terraform makes: stack.tftest.hcl compares the two.
        self.bill = {
            line["id"]: line["quantity"]["axes250"]
            for line in self.prices["lines"]
            if line["counted"] == "fleet" and line["quantity"]["axes250"]
        }
        count = {line.split("/")[0]: n for line, n in self.bill.items() if "7g" in line}
        self.fleet = fleet(count["app"], 12, count["cassandra"], count["media"], count["chat-worker"], count["media-worker"])
        self.fleet["profile"] = "axes250"
        self.approval = {
            **self.prices["axes250"]["approval"],
            "approved_max_cost_usd": 150, "approved_max_runtime_seconds": 28800, "cleanup_cost_reserve_usd": 10,
        }  # fmt: skip
        self.fleet["budget"] = {"began": "2026-12-30T10:00:00Z", "spent": 0, "bill": self.bill, "approval": self.approval}
        self.fleet["repair"] = {
            "documents": {name: {"name": f"chat-load-r12261530-{name}", "version": "1"} for name in ("diagnose", "restart")},
            "services": {"cassandra": ["cassandra"], "kafka": ["kafka", "zookeeper"]},
        }

    def budget(self):
        return json.loads(files(self.fleet, "control")["budget.json"])

    def test_the_machines(self):
        machines = {line: n for line, n in self.bill.items() if line.split("/")[0] not in ("control", "redis", "postgres", "disk", "logs", "repair")}
        self.assertEqual(machines, {
            "app/c7g.xlarge": 12, "cassandra/r7g.xlarge": 12, "kafka/m7g.xlarge": 3, "media/c7g.large": 2,
            "chat-worker/c7g.xlarge": 15, "media-worker/c7g.2xlarge": 3,
        })  # fmt: skip
        machines["control/m7g.xlarge"] = self.bill["control/m7g.xlarge"]
        self.assertEqual(sum(machines.values()), 48)
        self.assertEqual(sum(n * self.vcpus[line.split(".")[1]] for line, n in machines.items()), 200)
        self.assertEqual((self.bill["redis/cache.r7g.large"], self.bill["postgres/db.r7g.large-2zones"]), (2, 1))

    def test_run_json(self):
        got = json.loads(files(self.fleet, "control")["run.json"])
        self.assertEqual(got["profile"], "axes250")
        self.assertEqual(got["gateways"], [f"http://10.0.1.{i}:8080" for i in range(11, 23)])
        self.assertEqual(
            got["workers"],
            [{"id": f"worker-{i}", "url": f"http://10.0.2.{50 + i}:7070", "role": "chat" if i < 15 else "media"} for i in range(18)],
        )
        self.assertEqual({name: len(got["admin"][name]) for name in ("chat", "gateway", "cassandra", "kafka", "livekit", "coturn")},
                         {"chat": 12, "gateway": 12, "cassandra": 12, "kafka": 3, "livekit": 2, "coturn": 2})  # fmt: skip
        self.assertEqual((len(got["agents"]), len({a["url"] for a in got["agents"]})), (48, 48))
        self.assertEqual(
            got["caps"],
            {"server_users": 30000, "worker_users": 24000, "worker_sends": 4100, "worker_calls": 1000, "budget": "/var/lib/load/budget.json"},
        )

    def test_how_to_repair(self):
        got = json.loads(files(self.fleet, "control")["run.json"])["repair"]
        self.assertEqual(got, {"region": "ap-south-1", "tag": "r12261530", **self.fleet["repair"]})
        self.fleet["repair"] = None
        self.assertNotIn("repair", json.loads(files(self.fleet, "control")["run.json"]))

    def test_the_repo_approves_nothing(self):
        self.assertEqual(self.prices["axes250"]["approval"],
                         {"soft_budget_usd": 100, "nominal_runtime_seconds": 21600, "guaranteed_cleanup_reserve_seconds": 3600})  # fmt: skip

    def test_the_limit_of_a_server_is_that_of_the_service(self):
        with open(os.path.join(HERE, "app.compose.yaml"), encoding="utf-8") as f:
            limit = int(re.search(r'CONN_MAX: "(\d+)"', f.read())[1])
        self.assertEqual(render.CAPS["axes250"]["server_users"], limit)

    def test_shards(self):
        lists = [settings(files(self.fleet, f"app-{i}")["host.env"])["CHAT_SHARDS"].split(",") for i in range(1, 13)]
        self.assertEqual(collections.Counter(itertools.chain(*lists)), {f"s{i}": 3 for i in range(12)})
        self.assertTrue(all(len(mine) == 3 for mine in lists), lists)

    def test_the_other_profiles_have_no_limits(self):
        got = files(fleet(), "control")
        self.assertNotIn("caps", json.loads(got["run.json"]))
        self.assertNotIn("budget.json", got)

    def test_budget(self):
        self.prices.update(tax={"percent": 10}, checked="2026-12-28", lines=[
            {"id": "a", "counted": "fleet", "price": 0.5, "per": "hour"},
            {"id": "b", "counted": "fleet", "price": 0.2, "per": "started-hour"},
            {"id": "c", "counted": "fleet", "price": 0.72, "per": "month"},
            {"id": "not here", "counted": "fleet", "price": 100, "per": "hour"},
            {"id": "d", "counted": "estimate", "price": 2, "per": "run", "quantity": {"axes250": 3}},
            {"id": "e", "counted": "estimate", "price": 0.01, "per": "run", "by": "messages", "quantity": {"axes250": 400}},
            {"id": "f", "counted": "estimate", "price": 0.1, "per": "run", "by": "files", "quantity": {"axes250": 5}},
            {"id": "g", "counted": "estimate", "price": 0.1, "per": "run", "by": "evidence", "quantity": {"axes250": 40}},
        ])  # fmt: skip
        self.prices["axes250"]["use"] = {"messages": 200_000_000, "files_gb": 50, "evidence_gb": 20}
        given = {"began": "2026-12-30T10:00:00Z", "spent": 7, "bill": {"a": 10, "b": 2, "c": 100}, "approval": self.approval}
        self.assertEqual(render.budget({"profile": "axes250", "budget": given}, self.prices), {
            "currency": "USD", "taken": "2026-12-28T00:00:00Z", "began": "2026-12-30T10:00:00Z",
            "hourly": 6.05,  # (5 + 0.4 + 0.1) x 1.1
            "once": 14.04,  # 7 + (0.4 + 6) x 1.1
            "per_million_messages": 0.022,  # 4 x 1.1 / 200
            "per_million_copies": 0,
            "per_gb": 0.22,  # 4 x 1.1 / 20
            "per_gb_files": 0.011,  # 0.5 x 1.1 / 50
            "after": 5400 * 10**9, "approval": self.approval,
        })  # fmt: skip
        given["bill"]["x"] = 1
        with self.assertRaisesRegex(ValueError, "no price for"):
            render.budget({"profile": "axes250", "budget": given}, self.prices)
        with self.assertRaisesRegex(ValueError, "when the run began"):
            render.budget({"profile": "axes250", "budget": None}, self.prices)
        with self.assertRaisesRegex(ValueError, "what is approved"):
            render.budget({"profile": "axes250", "budget": {**given, "approval": None}}, self.prices)

    def forecast(self, load, messages, files_gb, evidence_gb):
        """What the load tool calculates, if the load ends so many hours after the start."""
        b = self.budget()
        return (b["once"] + b["hourly"] * (load + b["after"] / 3600e9) + messages / 1e6 * b["per_million_messages"]
                + files_gb * b["per_gb_files"] + evidence_gb * b["per_gb"])  # fmt: skip

    def test_the_forecast_is_that_of_cost_sh(self):
        cost = float(subprocess.run([os.path.join(HERE, "..", "cost.sh"), "axes250", "--total"], capture_output=True, text=True, check=True).stdout)
        # cost.sh rounds 6.5 started hours up to 7; the load tool always counts one hour more.
        self.assertAlmostEqual(self.forecast(5, 220_914_120, 575, 22), cost + 0.5 * (2 * 0.1792 + 3 * 0.013) * 1.18, delta=0.02)

    def test_the_readme_has_the_costs(self):
        """6.5 and 8.5 hours, with the deletion: at the expected limit, and if all passes."""
        with open(os.path.join(HERE, "..", "README.md"), encoding="utf-8") as f:
            text = f.read()
        for name, load, messages, files_gb, evidence_gb in [
            ("Expected: about 20 million messages", 5, 20e6, 144, 3),
            ("Expected, with two hours more at the limit: 30 million", 7, 30e6, 200, 4.5),
            ("Everything passes: 221 million messages", 5, 220_914_120, 575, 22),
            ("Everything passes, and it takes two hours more", 7, 220_914_120, 575, 22),
        ]:
            with self.subTest(name):
                self.assertIn(f"| {name} | {load + 1.5} | {self.forecast(load, messages, files_gb, evidence_gb):.0f} |", text)

    def test_an_hour_stays_after_the_load(self):
        # test.sh gives the load tool the time of the deletion; it ends the load saveIn before.
        with open(os.path.join(HERE, "../../../test/load/cmd/load/runs.go"), encoding="utf-8") as f:
            text = f.read()
        self.assertIn("const saveIn = time.Hour\n", text)
        self.assertIn("o.End = at.Add(-saveIn)", text)
        self.assertEqual(self.prices["hours"]["axes250"] * 3600, self.approval["nominal_runtime_seconds"])
        self.assertEqual(self.budget()["after"], (1 + self.prices["hours_to_delete"]) * 3600e9)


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

    def test_the_memory_of_an_app_server_is_enough_for_all_limits(self):
        with open(os.path.join(HERE, "app.compose.yaml"), encoding="utf-8") as f:
            text = f.read()
        limits = [int(m) for m in re.findall(r"mem_limit: (\d+)m\n", text)]
        self.assertEqual(len(limits), 1 + len(render.PORTS))
        self.assertLessEqual(sum(limits), 7.6 * 1024)
        # Go must notice its limit before the container is killed.
        for go, container in re.findall(r"GOMEMLIMIT: (\d+)MiB\n(?:    volumes: .*\n)?    mem_limit: (\d+)m\n", text):
            self.assertLess(int(go), int(container))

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
