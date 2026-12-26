"""Runs the operator's scripts with stand-ins for aws, terraform and ssh.

What matters most here is when they refuse. Run with:

    python3 -m unittest operator_test
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
RUN = "r12261530"
BUCKET = "chat-load-test-artifacts-x"
MACHINES = {"app": (6, "c7g.xlarge"), "worker": (3, "c7g.xlarge"), "control": (1, "m7g.xlarge")}
IMAGES = [
    f"images/{f}"
    for f in ("images.env", "app.tar.gz", "cassandra.tar.gz", "kafka.tar.gz", "media.tar.gz", "control.tar.gz",
              "bin/load", "bin/docker-compose", "bin/jmx-exporter.jar")
]  # fmt: skip
PARAMETERS = ["log_min_duration_statement", "log_lock_waits", "log_error_verbosity"]


def utc(seconds):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(seconds))


# ---- The stand-ins ----


def aws(world, args):
    command = " ".join(args[:2])
    option = dict(zip(args, args[1:]))
    if command == "sts get-caller-identity":
        print(world["account"])
    elif command == "lambda invoke":
        with open(args[-1], "w", encoding="utf-8") as f:
            json.dump(world["report"], f)
        print(json.dumps({"StatusCode": 200, **world["invoke"]}))
    elif command == "scheduler get-schedule":
        print(world["schedule"])
    elif command == "s3 ls":
        print("\n".join(f"2026-12-26 10:00:00 1 {key}" for key in world["images"]))
        if "--summarize" in args:
            print(f"\nTotal Objects: {world['evidence'][0]}\n   Total Size: {world['evidence'][1]}")
        return 0 if world["images"] else 1
    elif command == "s3 sync":
        for name, text in world["download"].items():
            with open(os.path.join(args[-1], name), "w", encoding="utf-8") as f:
                f.write(text)
    elif command == "s3api head-object":
        if option["--key"] not in world["saved"]:
            return 254
        print(world["saved"][option["--key"]])
    elif command == "service-quotas get-service-quota":
        print(world["quota"])
    elif command == "ec2 describe-instance-type-offerings":
        print("\t".join(world["types"]))
    elif command == "rds describe-engine-default-parameters":
        print("\n".join(world["parameters"]))
    elif command in ("rds describe-orderable-db-instance-options", "elasticache describe-cache-engine-versions"):
        print(world["offers"])
    elif command == "rds describe-db-instances" and "--db-instance-identifier" in args:
        print(world["zone"])
    elif command == "rds describe-db-log-files":
        print("error/postgresql.log.2026-12-26-10")
    elif args[1] in ("get-role", "get-user", "get-function"):
        if args[3] not in world["free"]:
            print("An error occurred (NoSuchEntity)", file=sys.stderr)
            return 254
    else:
        print(world["left"].get(args[1], ""))
    return 0


def terraform(world, args):
    where, command, rest = os.path.basename(args[0]), args[1], args[2:]
    if command == "output":
        outputs = world[where]
        if rest[-1] in outputs:
            print(json.dumps(outputs[rest[-1]]) if "-json" in rest else outputs[rest[-1]], end="")
        else:
            print("Warning: No outputs found", file=sys.stderr)  # and the exit code is 0
    elif command == "show":
        print(json.dumps(world["plan"]))
    elif command == "state":
        print("\n".join(world["state"]))
    return 0


def stand_in(tool, args):
    with open(os.environ["WORLD"], encoding="utf-8") as f:
        world = json.load(f)
    with open(os.environ["CALLS"], "a+", encoding="utf-8") as f:
        f.seek(0)
        done = f.read()
        f.write(f"{tool} {' '.join(args)}\n")
    for call, change in world["after"].items():  # what is different after a call
        if call in done:
            world.update(change)
    if any(call in " ".join(args) for call in world["fails"]):
        return 1
    return {"aws": aws, "terraform": terraform, "ssh": lambda *_: world["ssh"]}[tool](world, args)


# ---- The tests ----


def plan():
    def resource(address, kind, **values):
        return {"address": address, "type": kind, "values": values, "change": {"actions": ["create"]}}

    resources = [
        resource(f'aws_instance.node["{name}-{i}"]', "aws_instance", instance_type=size, tags={"role": name})
        for name, (count, size) in MACHINES.items()
        for i in range(count)
    ] + [
        resource("aws_db_instance.postgres", "aws_db_instance", engine_version="18.7", instance_class="db.r7g.large"),
        resource("aws_db_parameter_group.postgres", "aws_db_parameter_group", parameter=[{"name": n} for n in PARAMETERS]),
        resource("aws_elasticache_replication_group.redis", "aws_elasticache_replication_group", engine_version="9.1"),
    ]
    with open(os.path.join(HERE, "prices.json"), encoding="utf-8") as f:
        lines = json.load(f)["lines"]
    bill = {line["id"]: line["quantity"]["pilot"] for line in lines if line["counted"] == "fleet"}
    return {
        "variables": {"zone": {"value": "ap-southeast-2a"}},
        "planned_values": {
            "outputs": {"bill": {"value": bill}, "vcpus": {"value": 68}},
            "root_module": {"resources": resources},
        },
        "resource_changes": resources,
    }


class Scripts(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder)
        for file in os.listdir(HERE):
            if file.endswith(".sh") or file == "prices.json":
                shutil.copy(os.path.join(HERE, file), self.folder)
        for folder in ("bin", "guard", "stack"):
            os.mkdir(self.path(folder))
        shutil.copy(os.path.join(HERE, "stack", "security.tf"), self.path("stack"))
        for tool in ("aws", "terraform", "ssh"):
            self.write(f"bin/{tool}", f'#!/bin/sh\nexec "{sys.executable}" "{os.path.abspath(__file__)}" {tool} "$@"\n')
            os.chmod(self.path("bin", tool), 0o755)
        self.write("key.pub", "ssh-ed25519 AAAA")
        self.write(
            "settings.env",
            f"AWS_PROFILE=test\nACCOUNT_ID=123456789012\nOPERATOR_CIDR=203.0.113.7/32\nSSH_PUBLIC_KEY_FILE={self.path('key.pub')}\n",
        )
        self.price_date(time.time())

        ends = utc(time.time() + 2.5 * 3600)
        found = {kind: [] for kind in ("instances", "databases", "caches", "volumes", "addresses")}
        report = {"project": "chat-load-test", "run_id": RUN, "expires_at": ends, "found": found, "deleted": found, "errors": []}
        machines = sum(count for count, _ in MACHINES.values())
        everything = {**found, "instances": [f"i-{i}" for i in range(machines)], "databases": ["db"], "caches": ["redis"]}
        fleet = {"hosts": [{"name": "control", "ip": "10.0.0.10"}, {"name": "app-1", "ip": "10.0.1.11"}] + [{"name": f"x{i}", "ip": "10.0.1.99"} for i in range(machines - 2)]}
        self.world = {
            "account": "123456789012",
            "guard": {"run_id": RUN, "expires_at": ends, "artifact_bucket": BUCKET},
            "stack": {},
            "report": report,
            "invoke": {},
            "schedule": "ENABLED",
            "images": IMAGES,
            "quota": 256.0,
            "types": ["c7g.xlarge", "m7g.xlarge", "t4g.nano"],
            "parameters": PARAMETERS,
            "offers": 1,
            "zone": "ap-southeast-2a",
            "plan": plan(),
            "state": [],
            "left": {},
            "free": [],
            "saved": {},
            "evidence": [0, 0],
            "download": {},
            "ssh": 0,
            "fails": [],
            "after": {
                "stack apply": {
                    "report": {**report, "found": everything},
                    "stack": {"fleet": fleet, "control_address": "198.51.100.4", "postgres_id": "chat-load-test-1", "redis_id": "chat-load-test-1"},
                    "state": ["aws_instance.node"],
                },
                "stack destroy": {"state": [], "left": {}},
            },
        }  # fmt: skip

    def path(self, *parts):
        return os.path.join(self.folder, *parts)

    def write(self, name, text):
        os.makedirs(os.path.dirname(self.path(name)), exist_ok=True)
        with open(self.path(name), "w", encoding="utf-8") as f:
            f.write(text)

    def read(self, name):
        with open(self.path(name), encoding="utf-8") as f:
            return f.read()

    def price_date(self, seconds):
        prices = json.loads(self.read("prices.json"))
        prices["checked"] = time.strftime("%Y-%m-%d", time.gmtime(seconds))
        self.write("prices.json", json.dumps(prices))

    def script(self, name, *args, typed="", **env):
        """Starts a script; returns its exit code, all it printed, and the calls it made."""
        self.write("world.json", json.dumps(self.world))
        self.write("calls", "")
        done = subprocess.run(
            ["/bin/bash", self.path(name), *args],
            input=typed, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120, check=False,
            env={"PATH": f"{self.path('bin')}:{os.environ['PATH']}", "HOME": self.folder,
                 "WORLD": self.path("world.json"), "CALLS": self.path("calls"), **env},
        )  # fmt: skip
        return done.returncode, done.stdout, self.read("calls")

    def up(self, *args, typed=RUN + "\n", **env):
        return self.script("up.sh", "--profile", "pilot", "--approve-spend", *args, typed=typed, **env)

    def refuses(self, result, why):
        code, text, calls = result
        self.assertNotEqual(code, 0, text)
        self.assertIn(why, text)
        self.assertNotIn(" apply", calls, "it made something although it should refuse")


class Up(Scripts):
    def test_makes_the_machines(self):
        code, text, calls = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("6 x c7g.xlarge for app\n", text)  # the list of machines
        self.assertIn("PostgreSQL with a standby", text)  # the bill
        self.assertLess(calls.index("lambda invoke"), calls.index("stack apply"))
        self.assertNotIn("reboot-db-instance", calls)
        given = json.loads(self.read("stack/run.auto.tfvars.json"))
        self.assertEqual((given["run_id"], given["expires_at"]), (RUN, self.world["guard"]["expires_at"]))
        self.assertEqual(json.loads(self.read(f".run/runs/{RUN}.json"))["profile"], "pilot")
        self.assertIn("Host app-1\n  HostName 10.0.1.11\n  ProxyJump control\n", self.read(".run/ssh_config"))
        self.assertIn("Host control\n  HostName 198.51.100.4\n", self.read(".run/ssh_config"))

    def test_moves_the_database_into_the_right_zone(self):
        self.world["zone"] = "ap-southeast-2b"
        code, text, calls = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("reboot-db-instance --db-instance-identifier chat-load-test-1 --force-failover", calls)

    def test_needs_the_approval_before_anything_else(self):
        result = self.script("up.sh", "--profile", "pilot", typed=RUN + "\n")
        self.refuses(result, "--approve-spend")
        self.assertEqual(result[2], "", "it asked AWS something")

    def test_refuses(self):
        now = time.time()
        report = self.world["report"]
        for name, change, why in [
            ("another account", {"account": "999999999999"}, "another account"),
            ("no switch", {"guard": {}}, "Run arm.sh first"),
            ("too long", {"guard": {**self.world["guard"], "expires_at": utc(now + 6.2 * 3600)}}, "more than 6 hours"),
            ("too short", {"guard": {**self.world["guard"], "expires_at": utc(now + 1800)}}, "less than an hour"),
            ("over", {"guard": {**self.world["guard"], "expires_at": utc(now - 60)}}, "less than an hour"),
            ("switch for another run", {"report": {**report, "run_id": "r01010000"}}, "dead-man switch does not work"),
            ("switch for another time", {"report": {**report, "expires_at": utc(now)}}, "dead-man switch does not work"),
            ("switch that cannot look", {"report": {**report, "errors": ["databases: denied"]}}, "dead-man switch does not work"),
            ("switch that fails", {"invoke": {"FunctionError": "Unhandled"}}, "dead-man switch does not work"),
            ("switch without a clock", {"schedule": "DISABLED"}, "dead-man switch does not work"),
            ("no images", {"images": []}, "images.env is not in the bucket"),
            ("one image missing", {"images": IMAGES[:-1]}, "bin/jmx-exporter.jar is not in the bucket"),
            ("small quota", {"quota": 5.0}, "needs 68 vCPUs, and the account may use 5"),
            ("no such machines", {"types": ["m7g.xlarge"]}, "ap-southeast-2a has no c7g.xlarge"),
            ("no such database", {"offers": 0}, "RDS does not offer PostgreSQL 18.7 on db.r7g.large"),
            ("fixed parameter", {"parameters": PARAMETERS[1:]}, "RDS does not let us set log_min_duration_statement"),
            ("bad plan", {"fails": ["stack plan "]}, ""),
        ]:
            with self.subTest(name):
                before = dict(self.world)
                self.world.update(change)
                self.refuses(self.up(), why)
                self.world = before

    def test_refuses_old_prices(self):
        for days in (31, -2):
            with self.subTest(days=days):
                self.price_date(time.time() - days * 86400)
                self.refuses(self.up(), "not within the last 30 days")

    def test_refuses_without_the_name(self):
        for typed in ("", "yes\n", "\n"):
            with self.subTest(typed=typed):
                self.refuses(self.up(typed=typed), "")

    def test_counts_earlier_runs(self):
        bill = self.world["plan"]["planned_values"]["outputs"]["bill"]["value"]
        now = time.time()

        def earlier(hours):
            run = {"run_id": "r12250900", "profile": "climb", "expires_at": utc(now - 3600), "started": now - 3600 - hours * 3600, "ended": now - 3600, "bill": bill}
            self.write(".run/runs/r12250900.json", json.dumps(run))

        earlier(2)
        self.assertEqual(self.up()[0], 0)
        os.remove(self.path(f".run/runs/{RUN}.json"))
        earlier(12)
        self.refuses(self.up(), "90% of the budget or more")
        code, text, _ = self.up(LOAD_TEST_BUDGET_USD="120")
        self.assertEqual(code, 0, text)

    def test_the_limit_is_45_and_not_a_cent_less(self):
        # A stand-in for cost.sh, which gives these sums for the run before and this one.
        self.write("cost.sh", '#!/bin/sh\ncase "$*" in *bill-of-run*) echo "$EARLIER" ;; *) echo "$NOW" ;; esac\n')
        os.chmod(self.path("cost.sh"), 0o755)
        self.write(".run/runs/r12250900.json", json.dumps({"profile": "pilot", "expires_at": utc(0), "started": 0, "bill": {}}))
        for earlier, now, allowed in [
            ("0", "44.99", True), ("0", "45.00", False), ("0", "45.01", False), ("32.27", "12.72", True),
            ("32.28", "12.72", False), ("44.9", "0.1", False), ("22.5", "22.49", True), ("45", "0.5", False),
        ]:  # fmt: skip
            with self.subTest(earlier=earlier, now=now):
                result = self.up(EARLIER=earlier, NOW=now)
                if allowed:
                    self.assertEqual(result[0], 0, result[1])
                    os.remove(self.path(f".run/runs/{RUN}.json"))
                else:
                    self.refuses(result, "90% of the budget or more")

    def test_counts_half_an_hour_for_the_deletion(self):
        code, text, _ = self.up()  # its end is in 2.5 hours
        self.assertEqual(code, 0, text)
        self.assertIn("pilot for 3 hours", text)

    def test_counts_a_run_that_stopped_halfway(self):
        self.world["fails"] = ["stack apply "]
        code, text, _ = self.up()
        self.assertNotEqual(code, 0)
        self.assertIn("what is there costs money", text)
        # Nobody has noted its end, and the switch is set for the next run.
        self.world["fails"] = []
        self.world["guard"]["run_id"] = self.world["report"]["run_id"] = "r12261900"
        code, text, _ = self.up(typed="r12261900\n")
        self.assertEqual(code, 0, text)
        full = subprocess.run([self.path("cost.sh"), "pilot", "--total"], capture_output=True, text=True, check=True).stdout.strip()
        # It began some seconds later than its switch was set.
        self.assertAlmostEqual(float(re.search(r"Earlier runs: ([\d.]+) USD", text)[1]), float(full), delta=0.03)

    def test_counts_a_run_from_its_first_call(self):
        run = {"run_id": RUN, "profile": "pilot", "expires_at": self.world["guard"]["expires_at"], "started": time.time() - 3 * 3600, "bill": {}}
        self.write(f".run/runs/{RUN}.json", json.dumps(run))
        code, text, _ = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("pilot for 6 hours", text)
        self.assertAlmostEqual(json.loads(self.read(f".run/runs/{RUN}.json"))["started"], run["started"])

    def test_break250_needs_a_new_budget(self):
        args = ("--profile", "break250", "--approve-spend")
        for budget in ({}, {"LOAD_TEST_BUDGET_USD": "50"}):
            with self.subTest(budget):
                self.refuses(self.script("up.sh", *args, typed=RUN + "\n", **budget), "break250 is not part of the budget")
        code, text, _ = self.script("up.sh", *args, typed=RUN + "\n", LOAD_TEST_BUDGET_USD="100")
        self.assertEqual(code, 0, text)

    def test_warns_if_the_switch_misses_a_machine(self):
        self.world["after"]["stack apply"]["report"]["found"]["instances"].pop()
        code, text, _ = self.up()
        self.assertNotEqual(code, 0)
        self.assertIn("DOES NOT SEE EVERYTHING", text)


class Arm(Scripts):
    def test_sets_the_switch(self):
        code, text, calls = self.script("arm.sh", "--hours", "2.5")
        self.assertEqual(code, 0, text)
        self.assertIn("The switch works", text)
        given = json.loads(self.read("guard/run.auto.tfvars.json"))
        self.assertRegex(given["run_id"], r"^r\d{8}$")
        self.assertRegex(given["expires_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertLess(abs(_seconds(given["expires_at"]) - time.time() - 2.5 * 3600), 60)
        self.assertNotIn("auto-approve", calls)

    def test_refuses_other_times(self):
        for hours in ("0", "0.5", "6.1", "7", "-1", "six", "", "nan"):
            with self.subTest(hours=hours):
                self.refuses(self.script("arm.sh", "--hours", hours), "--hours <1 to 6>")

    def test_does_not_forget_a_run(self):
        for change in ({"left": {"describe-instances": "i-1"}}, {"left": {"describe-replication-groups": "g"}}, {"state": ["aws_vpc.main"]}):
            with self.subTest(change):
                before = dict(self.world)
                self.world.update(change)
                self.refuses(self.script("arm.sh", "--hours", "3"), "down.sh")
                self.world = before


class Limit(Scripts):
    def test_goes_to_both_stacks(self):
        for setting, want in [("", None), ("PERMISSIONS_BOUNDARY=\n", None), ("PERMISSIONS_BOUNDARY=some-limit\n", "some-limit")]:
            with self.subTest(setting):
                self.write("settings.env", "\n".join(l for l in self.read("settings.env").splitlines() if "BOUNDARY" not in l) + "\n" + setting)
                for script, stack in [(("arm.sh", "--hours", "2"), "guard"), (("up.sh", "--profile", "pilot", "--approve-spend"), "stack")]:
                    code, text, _ = self.script(*script, typed=RUN + "\n")
                    self.assertEqual(code, 0, text)
                    self.assertEqual(json.loads(self.read(f"{stack}/run.auto.tfvars.json"))["permissions_boundary"], want)


class Leftovers(Scripts):
    def test_names_what_is_free(self):
        self.world["free"] = ["chat-load-test-cassandra", "chat-load-test-media", "chat-load-test-guard"]
        code, text, calls = self.script("leftovers.sh")
        self.assertEqual(code, 0, text)
        for line in ("Role chat-load-test-cassandra (free)", "Login chat-load-test-media (free)", "The dead-man switch and its bucket"):
            self.assertIn(line, text)
        self.assertNotIn("Role chat-load-test-app", text)
        for everything in ("list-roles", "list-users", "get-resources"):
            self.assertNotIn(everything, calls)

    def test_does_not_hide_an_error(self):
        self.world["fails"] = ["iam get-role"]
        code, text, _ = self.script("leftovers.sh")
        self.assertNotEqual(code, 0)
        self.assertIn("Could not look for: Role", text)


class Down(Scripts):
    def setUp(self):
        super().setUp()
        self.world.update(self.world["after"].pop("stack apply"))

    def test_refuses_without_the_evidence(self):
        marker = f"runs/{RUN}/evidence/export.json"
        for name, saved in [("nothing saved", {}), ("a second test has begun", {marker: 0})]:
            with self.subTest(name):
                self.world["saved"] = saved
                code, text, calls = self.script("down.sh")
                self.assertNotEqual(code, 0)
                self.assertIn("Run export.sh", text)
                self.assertNotIn("destroy", calls)
                self.assertNotIn("lambda invoke", calls)

    def test_deletes_with_the_switch_and_then_with_terraform(self):
        started = time.time() - 7200
        run = {"run_id": RUN, "profile": "pilot", "expires_at": self.world["guard"]["expires_at"], "started": started, "bill": {"control/m7g.xlarge": 1}}
        self.write(f".run/runs/{RUN}.json", json.dumps(run))
        self.world["saved"] = {f"runs/{RUN}/evidence/export.json": 31377}
        code, text, calls = self.script("down.sh")
        self.assertEqual(code, 0, text)
        self.assertLess(calls.index('{"mode":"delete"}'), calls.index("stack destroy"))
        self.assertAlmostEqual(json.loads(self.read(f".run/runs/{RUN}.json"))["ended"], time.time(), delta=60)
        self.assertIn("has cost about", text)

    def test_a_late_call_does_not_count_the_time_since(self):
        # The switch has deleted everything a day ago. Only Terraform's list is left.
        now = time.time()
        self.world["report"]["found"] = {kind: [] for kind in self.world["report"]["found"]}
        run = {"run_id": RUN, "profile": "pilot", "expires_at": utc(now - 86400), "started": now - 86400 - 7200, "bill": {}}
        self.write(f".run/runs/{RUN}.json", json.dumps(run))
        code, text, _ = self.script("down.sh", "--force-lose-evidence")
        self.assertEqual(code, 0, text)
        self.assertAlmostEqual(json.loads(self.read(f".run/runs/{RUN}.json"))["ended"], now - 86400 + 1800, delta=60)

    def test_does_not_need_the_control_host(self):
        self.world["ssh"] = 255  # it has crashed
        code, text, calls = self.script("down.sh", "--force-lose-evidence")
        self.assertEqual(code, 0, text)
        self.assertIn('{"mode":"delete"}', calls)
        self.assertIn("stack destroy", calls)
        self.assertNotIn("ssh ", calls)

    def test_can_be_forced(self):
        code, text, calls = self.script("down.sh", "--force-lose-evidence")
        self.assertEqual(code, 0, text)
        self.assertIn("stack destroy", calls)

    def test_works_without_the_switch(self):
        self.world["invoke"] = {"FunctionError": "Unhandled"}
        code, text, calls = self.script("down.sh", "--force-lose-evidence")
        self.assertEqual(code, 0, text)
        self.assertIn("THE SWITCH DOES NOT WORK", text)
        self.assertIn("stack destroy", calls)

    def test_says_what_is_left(self):
        self.world["after"]["stack destroy"]["left"] = {"describe-db-instances": "chat-load-test-1\tdeleting"}
        code, text, _ = self.script("down.sh", "--force-lose-evidence")
        self.assertNotEqual(code, 0)
        self.assertIn("PostgreSQL\n  chat-load-test-1", text)


class Export(Scripts):
    def setUp(self):
        super().setUp()
        self.world.update(self.world["after"].pop("stack apply"))
        self.world["download"] = {"log.zst": "12345", "export.json": "{}"}
        self.world["evidence"] = [2, 7]

    def test_saves_everything(self):
        code, text, calls = self.script("export.sh")
        self.assertEqual(code, 0, text)
        self.assertIn("upload.sh --final", calls)
        self.assertIn("download-db-log-file-portion", calls)
        self.assertTrue(os.path.exists(self.path(f"evidence/{RUN}/managed/postgresql.log.2026-12-26-10")))

    def test_notices_what_is_missing(self):
        for name, change, why in [
            ("a file", {"evidence": [3, 9]}, "Not complete"),
            ("the marker", {"download": {"log.zst": "12345"}, "evidence": [1, 5]}, "export.json is missing"),
        ]:
            with self.subTest(name):
                shutil.rmtree(self.path("evidence"), ignore_errors=True)
                before = dict(self.world)
                self.world.update(change)
                code, text, _ = self.script("export.sh")
                self.assertNotEqual(code, 0, text)
                self.assertIn(why, text)
                self.world = before

    def test_takes_what_the_bucket_has_if_the_machine_is_gone(self):
        self.world["ssh"] = 255
        code, text, calls = self.script("export.sh")
        self.assertEqual(code, 0, text)
        self.assertIn("does not answer", text)
        self.assertIn("download-db-log-file-portion", calls)  # the database can still be there

    def test_saves_the_rest_if_one_part_fails(self):
        for fails, why in [("upload.sh --final", "missing, see above: the last files of the control host."),
                           ("rds describe-db-log-files", "missing, see above: the logs of the databases.")]:  # fmt: skip
            with self.subTest(fails):
                shutil.rmtree(self.path("evidence"), ignore_errors=True)
                self.world["fails"] = [fails]
                code, text, _ = self.script("export.sh")
                self.assertNotEqual(code, 0, text)
                self.assertIn(why, text)
                self.assertTrue(os.path.exists(self.path(f"evidence/{RUN}/log.zst")))


class Cost(unittest.TestCase):
    def cost(self, *args):
        done = subprocess.run([os.path.join(HERE, "cost.sh"), *args], capture_output=True, text=True, check=False)
        return done.stdout

    def test_every_line_has_its_source(self):
        with open(os.path.join(HERE, "prices.json"), encoding="utf-8") as f:
            prices = json.load(f)
        self.assertEqual(len({line["id"] for line in prices["lines"]}), len(prices["lines"]))
        for line in prices["lines"]:
            with self.subTest(line["id"]):
                self.assertEqual(set(line["quantity"]), set(prices["hours"]))
                self.assertIn(line["source"], prices["sources"])
                self.assertIn(line["per"], ("hour", "started-hour", "month", "run"))
                self.assertIn(line["counted"], ("fleet", "estimate"))
                self.assertTrue(line["confirmed"] or line["note"])

    def test_units_of_time(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json") as bill:
            for ids, hours, want in [
                ({"control/m7g.xlarge": 2}, 1.5, 2 * 0.204 * 1.5),
                ({"redis/cache.r7g.large": 2}, 1.5, 2 * 0.2104 * 2),  # a started hour is a whole one
                ({"disk/gp3-gb": 7200}, 1, 7200 * 0.096 / 720),
            ]:
                with self.subTest(ids):
                    bill.seek(0)
                    bill.truncate()
                    json.dump({}, bill)
                    bill.flush()
                    nothing = float(self.cost("pilot", "--hours", str(hours), "--bill", bill.name, "--total"))
                    bill.seek(0)
                    bill.truncate()
                    json.dump(ids, bill)
                    bill.flush()
                    got = float(self.cost("pilot", "--hours", str(hours), "--bill", bill.name, "--total"))
                    self.assertAlmostEqual(got - nothing, want * 1.18, delta=0.011)


def _seconds(text):
    import calendar

    return calendar.timegm(time.strptime(text, "%Y-%m-%dT%H:%M:%SZ"))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in ("aws", "terraform", "ssh"):
        sys.exit(stand_in(sys.argv[1], sys.argv[2:]))
    unittest.main()
