"""Runs the operator's scripts with stand-ins for aws, terraform and ssh.

What matters most here is when they refuse. Run with:

    python3 -m unittest operator_test
"""

import json
import os
import re
import shutil
import signal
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
        print(f"{world['schedule']}\tEvery 5 minutes from the expiry of run {world['clock'] or world['guard'].get('run_id')} on")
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
        print(world["disks"] if "ebs" in args else world["quota"])
    elif command == "ec2 run-instances":
        if option["--instance-type"] == world["stops"]:
            os.killpg(os.getpgrp(), signal.SIGTERM)  # like Ctrl-C: the script and this
        if option["--instance-type"] in world["refused"]:
            print("An error occurred (PendingVerification)", file=sys.stderr)
            return 254
        print("i-" + option["--instance-type"])
    elif command == "ec2 describe-instances" and "CpuOptions" in option["--query"]:
        print(json.dumps(world["others"]))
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
    if tool == "curl":
        print(world["address"])
        return 0
    return {"aws": aws, "terraform": terraform, "ssh": lambda *_: world["ssh"]}[tool](world, args)


# ---- The tests ----


def machine(kind, run="r01010000", spot=None, cores=4):
    return {"type": kind, "spot": spot, "cores": cores, "threads": 1, "run": run}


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
        "variables": {"zone": {"value": "ap-south-1a"}, "standby_zone": {"value": "ap-south-1b"}},
        "planned_values": {
            "outputs": {"bill": {"value": bill}, "vcpus": {"value": 68}},
            "root_module": {"resources": resources},
        },
        "resource_changes": resources,
    }


APPROVALS = [
    ({"cost": ""}, "APPROVED_MAX_COST_USD is missing"),
    ({"cost": "0"}, "APPROVED_MAX_COST_USD is missing"),
    ({"cost": "much"}, "APPROVED_MAX_COST_USD is missing"),
    ({"cost": "-5"}, "APPROVED_MAX_COST_USD is missing"),
    ({"runtime": ""}, "APPROVED_MAX_RUNTIME_SECONDS is missing"),
    ({"runtime": "6h"}, "APPROVED_MAX_RUNTIME_SECONDS is missing"),
    ({"runtime": "3599"}, "APPROVED_MAX_RUNTIME_SECONDS is 3599"),
    ({"runtime": "86401"}, "more than a day"),
    ({"reserve": ""}, "CLEANUP_COST_RESERVE_USD is missing"),
    ({"reserve": "150"}, "leaves nothing"),
]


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
        for tool in ("aws", "terraform", "ssh", "curl"):
            self.write(f"bin/{tool}", f'#!/bin/sh\nexec "{sys.executable}" "{os.path.abspath(__file__)}" {tool} "$@"\n')
            os.chmod(self.path("bin", tool), 0o755)
        self.write("key.pub", "ssh-ed25519 AAAA")
        self.write("key", "the private one")
        self.write(
            "settings.env",
            f"AWS_PROFILE=test\nACCOUNT_ID=123456789012\nOPERATOR_CIDR=203.0.113.7/32\nSSH_PUBLIC_KEY_FILE={self.path('key.pub')}\n"
            "APPROVED_MAX_COST_USD=150\nAPPROVED_MAX_RUNTIME_SECONDS=28800\nCLEANUP_COST_RESERVE_USD=10\n",
        )
        self.price_date(time.time())

        ends = utc(time.time() + 2.5 * 3600)
        found = {kind: [] for kind in ("instances", "databases", "caches", "volumes", "addresses", "endpoints")}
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
            "clock": None,  # the run that it is set for, if it is not that of the guard
            "images": IMAGES,
            "quota": 256.0,
            "disks": 50.0,
            "others": [],
            "refused": [],
            "stops": "",
            "address": "203.0.113.7",
            "types": ["c7g.xlarge", "m7g.xlarge", "t4g.nano"],
            "parameters": PARAMETERS,
            "offers": 1,
            "zone": "ap-south-1a",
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

    def approve(self, cost="150", runtime="28800", reserve="10"):
        others = [line for line in self.read("settings.env").splitlines() if not line.startswith(("APPROVED_", "CLEANUP_"))]
        self.write("settings.env", "\n".join([*others, f"APPROVED_MAX_COST_USD={cost}", f"APPROVED_MAX_RUNTIME_SECONDS={runtime}",
                                              f"CLEANUP_COST_RESERVE_USD={reserve}", ""]))  # fmt: skip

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
            input=typed, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120, check=False, start_new_session=True,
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

    def test_storage_mode(self):
        for line, want in [("", "journal"), ("STORAGE_MODE=\n", "journal"), ("STORAGE_MODE=today\n", "today"), ("STORAGE_MODE=split\n", "split")]:
            with self.subTest(line):
                settings = self.read("settings.env")
                self.write("settings.env", settings + line)
                code, text, _ = self.up()
                self.write("settings.env", settings)
                self.assertEqual(code, 0, text)
                self.assertIn(f"Storage mode of Chat: {want}\n", text)
                self.assertEqual(json.loads(self.read("stack/run.auto.tfvars.json"))["storage_mode"], want)
        self.write("settings.env", settings + "STORAGE_MODE=jurnal\n")
        self.refuses(self.up(), "STORAGE_MODE must be today, split or journal")

    def test_moves_the_database_into_the_right_zone(self):
        self.world["zone"] = "ap-south-1b"
        code, text, calls = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("reboot-db-instance --db-instance-identifier chat-load-test-1 --force-failover", calls)

    def test_a_refused_change_of_places_does_not_hide_the_way_in(self):
        self.world["zone"] = "ap-south-1b"
        self.world["fails"] = ["reboot-db-instance"]
        code, text, _ = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("IT DID NOT CHANGE", text)
        self.assertIn("Host control\n", self.read(".run/ssh_config"))

    def test_keys_from_a_file(self):
        """The scripts take keys from a file as text, and then use no profile."""
        self.write("bin/aws", '#!/bin/sh\nprintf "%s %s %s\\n" "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" "${AWS_PROFILE-none}" >> "$HOME/used"\n'
                              f'exec "{sys.executable}" "{os.path.abspath(__file__)}" aws "$@"\n')  # fmt: skip
        profile = self.read("settings.env")
        keys = self.path("my.env")
        both = "AWS_ACCESS_KEY_ID=AKIDEXAMPLE\nAWS_SECRET_ACCESS_KEY=a/b+c$(touch $HOME/ran)\n"
        for text, setting, why in [
            (both, "", None),
            (both, "AWS_PROFILE=test\n", "Leave one of them empty"),
            ("AWS_ACCESS_KEY_ID=AKIDEXAMPLE\nAWS_SECRET_ACCESS_KEY=\n", "", "has no AWS_ACCESS_KEY_ID= or no"),
            (None, "", "there is no file"),
        ]:
            with self.subTest(why=why):
                self.write("used", "")
                self.write("settings.env", profile.replace("AWS_PROFILE=test\n", setting) + f"AWS_KEYS_FILE={keys}\n")
                if text is None:
                    os.remove(keys)
                else:
                    self.write("my.env", text)
                result = self.up(AWS_PROFILE="from the shell", AWS_SESSION_TOKEN="old")
                if why:
                    self.refuses(result, why)
                    self.assertEqual(self.read("used"), "", "it asked AWS something")
                    continue
                self.assertEqual(result[0], 0, result[1])
                self.assertEqual(set(self.read("used").splitlines()), {"AKIDEXAMPLE a/b+c$(touch$HOME/ran) none"})
                self.assertFalse(os.path.exists(self.path("ran")), "the file was run")
                self.assertNotIn("a/b+c", result[1], "a key was printed")
        self.write("settings.env", profile.replace("AWS_PROFILE=test\n", ""))
        self.refuses(self.up(), "both empty")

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
            ("clock of the time before", {"clock": "r01010000"}, "dead-man switch does not work"),
            ("no room for disks", {"disks": 1.0}, "GB of gp3 disks, and the account may use 1.0 TiB"),
            ("no images", {"images": []}, "images.env is not in the bucket"),
            ("one image missing", {"images": IMAGES[:-1]}, "bin/jmx-exporter.jar is not in the bucket"),
            ("small quota", {"quota": 5.0}, "needs 68 vCPUs, and the account may use 5"),
            ("an old run", {"others": [machine("c7g.xlarge")] * 48}, "use 192 of its 256"),
            ("no such machines", {"types": ["m7g.xlarge"]}, "ap-south-1a has no c7g.xlarge"),
            ("no such database", {"offers": 0}, "RDS does not offer PostgreSQL 18.7 on db.r7g.large"),
            ("fixed parameter", {"parameters": PARAMETERS[1:]}, "RDS does not let us set log_min_duration_statement"),
            ("bad plan", {"fails": ["stack plan "]}, ""),
        ]:
            with self.subTest(name):
                before = dict(self.world)
                self.world.update(change)
                self.refuses(self.up(), why)
                self.world = before

    def test_goes_on_if_aws_does_not_answer(self):
        for name, change, why in [
            ("no right to see quotas", {"fails": ["service-quotas"]}, "how many vCPUs the account may use"),
            ("no quota", {"quota": None}, "how many vCPUs the account may use"),
            ("no right to see machines", {"fails": ["CpuOptions"]}, "how many vCPUs other machines use now"),
            ("an unclear answer about machines", {"others": {"Message": "?"}}, "how many vCPUs other machines use now"),
            ("no quota for disks", {"disks": "null"}, "how many TiB of gp3 disks"),
            ("no zones", {"types": []}, "which machines ap-south-1a has"),
            ("no right to see zones", {"fails": ["describe-instance-type-offerings"]}, "which machines ap-south-1a has"),
            ("no versions", {"offers": ""}, "whether it has PostgreSQL 18.7"),
            ("no right to see versions", {"fails": ["describe-cache-engine-versions"]}, "whether it has Valkey 9.1"),
            ("no parameters", {"parameters": []}, "which settings of PostgreSQL"),
            ("no right to see parameters", {"fails": ["describe-engine-default-parameters"]}, "which settings of PostgreSQL"),
            ("another address", {"address": "198.51.100.9"}, "Your address is 198.51.100.9"),
            ("too early", {"guard": {**self.world["guard"], "expires_at": utc(time.time() + 1.5 * 3600)}}, "too early for the whole plan"),
        ]:
            with self.subTest(name):
                before = dict(self.world)
                self.world.update(change)
                if "guard" in change:
                    self.world["report"] = {**self.world["report"], "expires_at": change["guard"]["expires_at"]}
                    self.world["after"]["stack apply"]["report"]["expires_at"] = change["guard"]["expires_at"]
                code, text, calls = self.up()
                self.assertEqual(code, 0, text)
                self.assertIn(why, text)
                self.assertLess(text.index("LOOK AT THIS FIRST"), text.index("Type the name"))
                self.assertIn("stack apply", calls)
                self.world = before
        self.assertNotIn("LOOK AT THIS FIRST", self.up()[1])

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
        for profile in ("break250", "break250x"):
            args = ("--profile", profile, "--approve-spend")
            for budget in ({}, {"LOAD_TEST_BUDGET_USD": "50"}):
                with self.subTest(profile, budget=budget):
                    self.refuses(self.script("up.sh", *args, typed=RUN + "\n", **budget), f"{profile} is not part of the budget")
        code, text, _ = self.script("up.sh", *args, typed=RUN + "\n", LOAD_TEST_BUDGET_USD="100")
        self.assertEqual(code, 0, text)

    def axes(self, **env):
        self.world["plan"]["planned_values"]["outputs"]["vcpus"]["value"] = 200
        return self.script("up.sh", "--profile", "axes250", "--approve-spend", typed=RUN + "\n", **env)

    def ends_in(self, hours):
        at = utc(time.time() + hours * 3600)
        self.world["guard"]["expires_at"] = self.world["report"]["expires_at"] = at
        self.world["after"]["stack apply"]["report"]["expires_at"] = at

    def test_nothing_starts_without_an_approval(self):
        for change, why in APPROVALS:
            for profile in ("axes250", "pilot") if change in ({"cost": ""}, {"runtime": ""}, {"reserve": ""}) else ("axes250",):
                with self.subTest(change, profile=profile):
                    self.approve(**change)
                    self.refuses(self.script("up.sh", "--profile", profile, "--approve-spend", typed=RUN + "\n"), why)
        self.approve(runtime="21599")
        self.refuses(self.axes(), "APPROVED_MAX_RUNTIME_SECONDS is 21599, and this needs 21600")

    def test_axes250_may_take_the_approved_time(self):
        self.ends_in(7.9)
        code, text, _ = self.axes()
        self.assertEqual(code, 0, text)
        self.assertIn("Approved: 150 USD, with 10 of them only for the cleanup, and 8 hours.", text)
        given = json.loads(self.read("stack/run.auto.tfvars.json"))["approval"]
        self.assertEqual(given, {
            "soft_budget_usd": 100, "approved_max_cost_usd": 150, "nominal_runtime_seconds": 21600,
            "approved_max_runtime_seconds": 28800, "guaranteed_cleanup_reserve_seconds": 3600, "cleanup_cost_reserve_usd": 10,
        })  # fmt: skip
        self.refuses(self.up(), "in more than 6 hours")  # the other profiles
        self.ends_in(8.1)
        self.refuses(self.axes(), "in more than 8 hours")

    def test_axes250_needs_newer_prices(self):
        self.price_date(time.time() - 15 * 86400)
        self.refuses(self.axes(), "not within the last 13 days")
        self.price_date(time.time() - 12 * 86400)
        code, text, _ = self.axes()
        self.assertEqual(code, 0, text)

    def test_axes250_needs_all_200_vcpus(self):
        self.world["quota"] = 199.0
        self.refuses(self.axes(), "needs 200 vCPUs, and the account may use 199")
        self.world["quota"] = 200.0
        for others, used in [
            ([machine("c7g.large", run="first", cores=2)], 2),  # first-machines.sh
            ([machine("m5.large", run=None, cores=1)], 1),  # somebody else
            ([machine("r7g.xlarge"), machine("c7g.xlarge")], 8),
            ([], 0),
            ([machine("c7g.xlarge", run=RUN)] * 48, 0),  # up.sh for the second time
            ([machine("c7g.xlarge", spot="spot"), machine("g5g.xlarge")], 0),  # they have quotas of their own
        ]:
            with self.subTest(used=used, others=len(others)):
                self.world["others"] = others
                result = self.axes()
                if used:
                    self.refuses(result, f"use {used} of its 200")
                else:
                    self.assertEqual(result[0], 0, result[1])
                    self.assertNotIn("other machines use now", result[1])

    def test_axes250_says_when_it_began_and_what_was_spent(self):
        # A stand-in for cost.sh: the sums of the runs before, and of this one.
        self.write("cost.sh", '#!/bin/sh\ncase "$*" in *bill-of-run*) echo 12.5 ;; *) echo "$NOW" ;; esac\n')
        os.chmod(self.path("cost.sh"), 0o755)
        for name, profile in [("r12250900", "axes250"), ("r12250800", "pilot")]:
            self.write(f".run/runs/{name}.json", json.dumps({"profile": profile, "expires_at": utc(0), "started": 0, "bill": {}}))
        self.refuses(self.axes(NOW="127.51"), "more than what is approved without the reserve for the cleanup")
        code, text, _ = self.axes(NOW="127.50")
        self.assertEqual(code, 0, text)
        self.assertIn("Note: this is above the planned 100 USD. It ends nothing.", text)
        given = json.loads(self.read("stack/run.auto.tfvars.json"))
        self.assertEqual(given["spent"], 12.5)
        began = json.loads(self.read(f".run/runs/{RUN}.json"))["started"]
        self.assertEqual(given["began"], utc(began))
        # The same command again, to go on: it began at the same time.
        code, text, _ = self.axes(NOW="87.5")
        self.assertEqual(code, 0, text)
        self.assertNotIn("Note:", text)
        self.assertEqual(json.loads(self.read("stack/run.auto.tfvars.json")), given)

    def test_warns_if_the_switch_misses_an_endpoint(self):
        self.world["plan"]["planned_values"]["outputs"]["bill"]["value"]["repair/endpoint"] = 3
        self.assertIn("DOES NOT SEE EVERYTHING", self.axes()[1])
        self.world["after"]["stack apply"]["report"]["found"]["endpoints"] = ["a", "b", "c"]
        code, text, _ = self.axes()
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

    def test_makes_the_roles_of_the_databases_before(self):
        _, _, calls = self.script("arm.sh", "--hours", "2.5")
        for service in ("rds", "elasticache"):
            self.assertIn(f"create-service-linked-role --aws-service-name {service}.amazonaws.com", calls)
        self.world["fails"] = ["create-service-linked-role"]  # no right to do that: AWS makes them itself
        code, text, _ = self.script("arm.sh", "--hours", "2.5")
        self.assertEqual(code, 0, text)
        self.assertIn("The role for rds was not made", text)

    def test_takes_the_approved_time(self):
        code, text, _ = self.script("arm.sh", "--approved")
        self.assertEqual(code, 0, text)
        given = json.loads(self.read("guard/run.auto.tfvars.json"))
        self.assertLess(abs(_seconds(given["expires_at"]) - time.time() - 8 * 3600), 60)

    def test_refuses_without_an_approval(self):
        for change, why in APPROVALS:
            for args in (("--approved",), ("--hours", "2.5")):
                with self.subTest(change, args=args):
                    self.approve(**change)
                    self.refuses(self.script("arm.sh", *args), why)
        self.approve(runtime="21599")
        self.refuses(self.script("arm.sh", "--approved"), "is 21599, and this needs 21600")
        self.approve(runtime="9000")
        self.assertEqual(self.script("arm.sh", "--hours", "2.5")[0], 0)
        self.refuses(self.script("arm.sh", "--hours", "2.51"), "is 9000, and this needs 9036")
        # It must hold whatever is in prices.json.
        prices = json.loads(self.read("prices.json"))
        prices["axes250"]["approval"]["guaranteed_cleanup_reserve_seconds"] = 3599
        self.write("prices.json", json.dumps(prices))
        self.refuses(self.script("arm.sh", "--approved"), "less than 3600")

    def test_says_all_that_is_missing(self):
        self.approve(cost="", runtime="", reserve="")
        _, text, _ = self.script("arm.sh", "--approved")
        for name in ("APPROVED_MAX_COST_USD", "APPROVED_MAX_RUNTIME_SECONDS", "CLEANUP_COST_RESERVE_USD"):
            self.assertIn(f"{name} is missing", text)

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


    def test_names_buckets_and_logs(self):
        self.world["left"] = {"list-buckets": "chat-load-test-media-1", "describe-log-groups": "/aws/lambda/chat-load-test-guard"}
        code, text, calls = self.script("leftovers.sh")
        self.assertEqual(code, 0, text)
        self.assertIn("  chat-load-test-media-1\n", text)
        self.assertIn("  /aws/lambda/chat-load-test-guard\n", text)
        self.assertIn("list-buckets --prefix chat-load-test-", calls)


class FirstMachines(Scripts):
    def test_starts_one_of_each_type_and_deletes_them(self):
        code, text, calls = self.script("first-machines.sh", "--approve-spend")
        self.assertEqual(code, 0, text)
        types = [
            "c7g.2xlarge", "c7g.large", "c7g.xlarge", "c8g.2xlarge", "c8g.large", "c8g.xlarge",
            "m7g.xlarge", "m8g.xlarge", "r7g.xlarge", "r8g.xlarge",
        ]  # fmt: skip
        self.assertEqual(calls.count("run-instances"), len(types))
        self.assertIn("terminate-instances --instance-ids " + " ".join(f"i-{t}" for t in types), calls)

    def test_says_what_was_refused_and_deletes_the_rest(self):
        self.world["refused"] = ["r7g.xlarge"]
        code, text, calls = self.script("first-machines.sh", "--approve-spend")
        self.assertNotEqual(code, 0)
        self.assertIn("Not started, see above: r7g.xlarge", text)
        self.assertIn("terminate-instances --instance-ids i-c7g.2xlarge", calls)

    def test_deletes_them_if_it_is_stopped(self):
        self.world["stops"] = "c7g.xlarge"  # the third one
        self.world["left"] = {"describe-instances": "i-c7g.large\ti-c7g.xlarge"}
        code, text, calls = self.script("first-machines.sh", "--approve-spend")
        self.assertNotEqual(code, 0, text)
        self.assertNotIn("m7g.xlarge", calls)
        self.assertIn("terminate-instances --instance-ids i-c7g.2xlarge i-c7g.large i-c7g.xlarge\n", calls)

    def test_needs_the_approval(self):
        code, text, calls = self.script("first-machines.sh")
        self.assertNotEqual(code, 0, text)
        self.assertNotIn("run-instances", calls)


class Disarm(Scripts):
    def test_does_not_delete_evidence_that_nobody_has(self):
        self.world["evidence"] = [2, 7]
        for name in ("managed/postgres-events.json", "export.json"):  # nothing, and then not all of it
            code, text, calls = self.script("disarm.sh")
            self.assertNotEqual(code, 0)
            self.assertIn("Run export.sh", text)
            self.assertNotIn("destroy", calls)
            self.write(f"evidence/{RUN}/{name}", "{}")
        self.write(f"evidence/{RUN}/log.zst", "12345")
        self.write(f"evidence/{RUN}/runs/1/charts/ticks.png", "made here")
        for args in ((), ("--force-lose-evidence",)):
            with self.subTest(args):
                code, text, calls = self.script("disarm.sh", *args)
                self.assertEqual(code, 0, text)
                self.assertIn("guard destroy", calls)
                shutil.rmtree(self.path("evidence"), ignore_errors=True)

    def test_stops_if_it_cannot_look_into_the_bucket(self):
        self.write("bin/aws", self.read("bin/aws").replace("exec ", 'case "$*" in "s3 ls"*) exit 254 ;; esac\nexec ', 1))
        code, text, calls = self.script("disarm.sh")
        self.assertNotEqual(code, 0, text)
        self.assertNotIn("destroy", calls)

    def test_works_if_there_was_no_test(self):
        self.assertEqual(self.script("disarm.sh")[0], 0)

    def test_works_if_the_switch_is_gone_already(self):
        self.world["guard"] = {}
        self.assertEqual(self.script("disarm.sh")[0], 0)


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
        self.assertIn("run down.sh now, in a second window", text)
        first, second = [call for call in calls.splitlines() if " s3 sync " in call]
        self.assertIn("--exclude */evidence/*", first)  # the report is here before what is large
        self.assertNotIn("--exclude", second)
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
                self.assertEqual("run down.sh now" in text, name == "a file")
                self.world = before

    def test_says_so_if_the_bucket_has_nothing(self):
        self.world.update({"images": [], "evidence": ["", ""], "download": {}})
        code, text, _ = self.script("export.sh")
        self.assertNotEqual(code, 0)
        self.assertIn("export.json is missing", text)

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
    def test_the_readme_has_the_same_hours(self):
        with open(os.path.join(HERE, "prices.json"), encoding="utf-8") as f:
            hours = json.load(f)["hours"]
        with open(os.path.join(HERE, "README.md"), encoding="utf-8") as f:
            text = f.read()
        row = re.search(r"^\| \*\*Hours for `arm\.sh`\*\* \|(.*)$", text, re.MULTILINE)[1]
        self.assertEqual([float(n) for n in re.findall(r"[\d.]+", row)], [hours[p] for p in ("pilot", "core", "climb", "break250", "axes250")])
        day = re.search(r"\*\*The day itself\*\*.*?arm\.sh --hours ([\d.]+)", text)[1]
        self.assertEqual(float(day), hours["break250"])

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
                ({"control/m7g.xlarge": 2}, 1.5, 2 * 0.1166 * 1.5),
                ({"redis/cache.r7g.large": 2}, 1.5, 2 * 0.1792 * 2),  # a started hour is a whole one
                ({"disk/gp3-gb": 7200}, 1, 7200 * 0.0912 / 720),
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
    if len(sys.argv) > 1 and sys.argv[1] in ("aws", "terraform", "ssh", "curl"):
        sys.exit(stand_in(sys.argv[1], sys.argv[2:]))
    unittest.main()
