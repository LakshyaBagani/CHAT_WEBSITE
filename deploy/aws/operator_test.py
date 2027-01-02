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

import placement_test

HERE = os.path.dirname(os.path.abspath(__file__))
RUN = "r12261530"
BUCKET = "chat-load-test-artifacts-x"
ZONE_ID = "aps1-az7"  # made up: no such zone
VCPUS = {"bk300": 300, "bk200": 200}
TYPES = {"app": "c7g.xlarge", "bookie": "r7g.xlarge", "kafka": "m7g.2xlarge", "media": "c7g.xlarge", "workers": "c7g.xlarge", "control": "m7g.xlarge"}
IMAGES = [
    f"images/{f}"
    for f in ("images.env", "app.tar.gz", "bookie.tar.gz", "kafka.tar.gz", "media.tar.gz", "control.tar.gz",
              "bin/load", "bin/e2e", "bin/docker-compose", "bin/jmx-exporter.jar")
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
    elif command == "s3 cp" and args[-1] == "-":
        print(world["versions"])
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
    elif command == "ec2 describe-instances" and "CpuOptions" in option.get("--query", ""):
        print(json.dumps(world["others"]))
    elif command == "ec2 describe-availability-zones":
        print(world["zone_id"] + "\tavailable")
    elif command in ("ec2 describe-instances", "ec2 describe-subnets") and "--query" not in args and world["found"]:
        print(json.dumps(world["found"][args[1] == "describe-subnets"]))
    elif command == "elasticache describe-cache-clusters" and "ReplicationGroupId" in option["--query"]:
        print(world["cache"])
    elif command == "ec2 describe-instance-type-offerings":
        print("\t".join(world["types"]))
    elif command == "rds describe-engine-default-parameters":
        print("\n".join(world["parameters"]))
    elif command in ("rds describe-orderable-db-instance-options", "elasticache describe-cache-engine-versions"):
        print(world["offers"])
    elif command == "rds describe-db-instances" and "--db-instance-identifier" in args:
        print(world["zone"] + ("\tFalse" if "MultiAZ" in option["--query"] else ""))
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


def ssh(world, args):
    """world["ssh"] is the exit code, or one for each command that fails."""
    codes = world["ssh"]
    if not isinstance(codes, dict):
        return codes
    return next((code for part, code in codes.items() if part in " ".join(args)), 0)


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
    return {"aws": aws, "terraform": terraform, "ssh": ssh}[tool](world, args)


# ---- The tests ----


def machine(kind, run="r01010000", spot=None, cores=4):
    return {"type": kind, "spot": spot, "cores": cores, "threads": 1, "run": run}


def fleet(profile):
    """The machines of a profile, and what AWS says about them."""
    planned = placement_test.inventory(profile)
    for n in planned:
        n["type"] = TYPES[n["cluster"]]
    text = json.dumps([planned, *placement_test.answers(planned)])
    return json.loads(text.replace("ap-south-1x", "ap-south-1a").replace("fixture-A", ZONE_ID))


def plan(profile, machines):
    def resource(address, kind, **values):
        return {"address": address, "type": kind, "values": values, "change": {"actions": ["create"]}}

    resources = [resource(f'aws_instance.node["{n["name"]}"]', "aws_instance", instance_type=n["type"], tags={"role": n["cluster"]}) for n in machines] + [
        resource("aws_db_instance.postgres", "aws_db_instance", engine_version="18.7", instance_class="db.r7g.large"),
        resource("aws_db_parameter_group.postgres", "aws_db_parameter_group", parameter=[{"name": n} for n in PARAMETERS]),
        resource("aws_elasticache_replication_group.redis", "aws_elasticache_replication_group", engine_version="9.1"),
    ]
    with open(os.path.join(HERE, "prices.json"), encoding="utf-8") as f:
        lines = json.load(f)["lines"]
    bill = {line["id"]: line["quantity"][profile] for line in lines if line["counted"] == "fleet"}
    return {
        "planned_values": {
            "outputs": {"bill": {"value": bill}, "vcpus": {"value": VCPUS[profile]}, "inventory": {"value": machines}},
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
    ({"reserve": "70"}, "leaves nothing"),
]


class Scripts(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder)
        for file in os.listdir(HERE):
            if file.endswith(".sh") or file in ("prices.json", "placement.py", "traffic.py", "traffic.json"):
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
            "APPROVED_MAX_COST_USD=70\nAPPROVED_MAX_RUNTIME_SECONDS=21600\nCLEANUP_COST_RESERVE_USD=5\n"
            # Made up, as a measurement would have found them.
            "QUALIFIED_SERVER_USERS=9000\nQUALIFIED_WORKER_USERS=20600\nQUALIFIED_WORKER_SENDS=1100\nQUALIFIED_WORKER_CALLS=210\n"
            f"PLACEMENT_ZONE=ap-south-1a\nPLACEMENT_ZONE_ID={ZONE_ID}\n",
        )
        self.price_date(time.time())
        # Two prices are not known yet, and up.sh does not start without them. These are made up.
        traffic = json.loads(self.read("traffic.json"))
        for rate in traffic["rates"].values():
            rate["usd"] = 0.01 if rate["usd"] is None else rate["usd"]
        self.write("traffic.json", json.dumps(traffic))

        ends = utc(time.time() + 4.95 * 3600)
        found = {kind: [] for kind in ("instances", "databases", "caches", "volumes", "addresses", "endpoints")}
        report = {"project": "chat-load-test", "run_id": RUN, "expires_at": ends, "found": found, "deleted": found, "errors": []}
        self.world = {
            "account": "123456789012",
            "guard": {"run_id": RUN, "expires_at": ends, "artifact_bucket": BUCKET},
            "stack": {},
            "report": report,
            "invoke": {},
            "schedule": "ENABLED",
            "clock": None,  # the run that it is set for, if it is not that of the guard
            "images": IMAGES,
            "versions": "SERVICES_TAG=x",  # what images.env in the bucket says
            "quota": 200.0,
            "disks": 50.0,
            "others": [],
            "refused": [],
            "stops": "",
            "address": "203.0.113.7",
            "types": ["c7g.xlarge", "m7g.xlarge", "m7g.2xlarge", "r7g.xlarge", "t4g.nano"],
            "parameters": PARAMETERS,
            "offers": 1,
            "zone": "ap-south-1a",
            "zone_id": ZONE_ID,
            "cache": "ap-south-1a",
            "found": None,  # what describe-instances and describe-subnets say after the start
            "plan": None,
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
                    "report": report,
                    "stack": {"control_address": "198.51.100.4", "postgres_id": "chat-load-test-1", "redis_id": "chat-load-test-1"},
                    "state": ["aws_instance.node"],
                },
                "stack destroy": {"state": [], "left": {}},
            },
        }  # fmt: skip
        self.fleet("bk200")

    def fleet(self, profile, planned=lambda machines: None, found=lambda instances, subnets: None):
        """The world for one of the two fleets, as it should be, and then with changes."""
        machines, instances, subnets = fleet(profile)
        planned(machines)
        found(instances["Reservations"][0]["Instances"], subnets["Subnets"])
        made = self.world["after"].get("stack apply", self.world)
        made["stack"] = {**made["stack"], "fleet": {"hosts": machines}}
        made["report"] = {**self.world["report"], "found": {
            **{kind: [] for kind in ("volumes", "addresses")}, "instances": [f"i-{i}" for i in range(len(machines))],
            "databases": ["db"], "caches": ["redis"], "endpoints": ["vpce-1", "vpce-2", "vpce-3"],
        }}  # fmt: skip
        self.world.update(quota=float(VCPUS[profile]), plan=plan(profile, machines), found=[instances, subnets])

    def settings(self, **values):
        lines = [line for line in self.read("settings.env").splitlines() if line.partition("=")[0] not in values]
        self.write("settings.env", "\n".join([*lines, *(f"{name}={value}" for name, value in values.items() if value is not None), ""]))

    def path(self, *parts):
        return os.path.join(self.folder, *parts)

    def write(self, name, text):
        os.makedirs(os.path.dirname(self.path(name)), exist_ok=True)
        with open(self.path(name), "w", encoding="utf-8") as f:
            f.write(text)

    def read(self, name):
        with open(self.path(name), encoding="utf-8") as f:
            return f.read()

    def approve(self, cost="70", runtime="21600", reserve="5"):
        self.settings(APPROVED_MAX_COST_USD=cost, APPROVED_MAX_RUNTIME_SECONDS=runtime, CLEANUP_COST_RESERVE_USD=reserve)

    def ends_in(self, hours):
        at = utc(time.time() + hours * 3600)
        for where in (self.world["guard"], self.world["report"], self.world["after"]["stack apply"]["report"]):
            where["expires_at"] = at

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

    def up(self, *args, profile="bk200", typed=RUN + "\n", **env):
        return self.script("up.sh", "--profile", profile, "--approve-spend", *args, typed=typed, PAUSE="0", **env)

    def refuses(self, result, why):
        code, text, calls = result
        self.assertNotEqual(code, 0, text)
        self.assertIn(why, text)
        self.assertNotIn(" apply", calls, "it made something although it should refuse")


class Up(Scripts):
    says = {"bk300": "70 machines, 300 vCPUs", "bk200": "47 machines, 200 vCPUs"}

    def test_makes_the_machines(self):
        for profile, servers in (("bk300", 44), ("bk200", 23)):
            with self.subTest(profile):
                shutil.rmtree(self.path(".run"), ignore_errors=True)
                self.fleet(profile)
                self.approve(cost={"bk300": "150", "bk200": "70"}[profile])
                code, text, calls = self.up(profile=profile)
                self.assertEqual(code, 0, text)
                self.assertEqual(text.count(f"{self.says[profile]}, all in ap-south-1a ({ZONE_ID})"), 2, text)  # before and after
                self.assertIn(f"{VCPUS[profile]} vCPUs, of at most 300, with the workers and the control host.", text)
                self.assertIn(f"{servers} x c7g.xlarge for app\n", text)  # the list of machines
                self.assertIn("services of AWS and not in this number", text)
                self.assertNotIn("LOOK AT THIS FIRST", text)
                self.assertLess(calls.index("lambda invoke"), calls.index("stack apply"))
                given = json.loads(self.read("stack/run.auto.tfvars.json"))
                self.assertEqual((given["run_id"], given["expires_at"], given["profile"]), (RUN, self.world["guard"]["expires_at"], profile))
                self.assertEqual((given["zone"], given["zone_id"], given["standby_zone"]), ("ap-south-1a", ZONE_ID, "ap-south-1b"))
                self.assertEqual(given["caps"], {"server_users": 9000, "worker_users": 20600, "worker_sends": 1100, "worker_calls": 210})
                self.assertEqual((given["keep_history"], given["chat_lanes"], given["chat_threads"]), (False, True, None))
                self.assertEqual(json.loads(self.read(f".run/runs/{RUN}.json"))["profile"], profile)
                self.assertRegex(self.read(".run/ssh_config"), r"Host app-1\n  HostName 10\.0\.1\.\d+\n  ProxyJump control\n")
                self.assertIn("Host control\n  HostName 198.51.100.4\n", self.read(".run/ssh_config"))

    def test_the_switches(self):
        for lanes, on in (("true", True), ("false", False)):
            with self.subTest(lanes=lanes):
                self.settings(KEEP_HISTORY="true", CHAT_LANES=lanes, CHAT_THREADS="4")
                code, text, _ = self.up()
                self.assertEqual(code, 0, text)
                self.assertIn("all stay for 30 days", text)
                # Nobody has measured anything without the lanes, so this is never silent.
                self.assertEqual("CHAT_LANES is false." in text, not on, text)
                given = json.loads(self.read("stack/run.auto.tfvars.json"))
                self.assertEqual((given["keep_history"], given["chat_lanes"], given["chat_threads"]), (True, on, 4))

    def test_never_more_than_300_vcpus(self):
        """Whatever the account allows, and whoever has changed the fleet."""
        self.approve(cost="150")
        for name, planned, vcpus, why in [
            ("Terraform counts more", lambda machines: None, 304, "This would have 304 vCPUs. The most for a run is 300, and nothing raises it."),
            ("one server more", lambda m: m.append({**m[0], "name": "app-45", "ip": "10.0.1.200"}), 300, "304 vCPUs, and the most for a run is 300"),
            ("nobody has counted", lambda machines: None, None, "This would have null vCPUs"),
        ]:
            with self.subTest(name):
                self.fleet("bk300", planned=planned)
                self.world["quota"] = 5000.0
                self.world["plan"]["planned_values"]["outputs"]["vcpus"]["value"] = vcpus
                self.refuses(self.up(profile="bk300"), why)
        for option in (("-var", "app=45"), ("--vcpus", "400"), ("--most", "400")):
            with self.subTest(option):
                result = self.up(*option, profile="bk300")
                self.refuses(result, "unknown option")
                self.assertEqual(result[2], "", "it asked AWS something")

    def test_never_asks_aws_for_more(self):
        self.fleet("bk300")
        self.approve(cost="150")
        self.world["quota"] = 200.0
        code, text, calls = self.up(profile="bk300")
        self.refuses((code, text, calls), "needs 300 vCPUs, and the account may use 200.0. bk200 is the same load on 200.")
        self.assertNotIn("request-service-quota-increase", calls)
        for file in os.listdir(HERE):
            if file.endswith((".sh", ".py")) and file != "operator_test.py":
                with open(os.path.join(HERE, file), encoding="utf-8") as f:
                    self.assertNotIn("quota-increase", f.read(), file)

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
        result = self.script("up.sh", "--profile", "bk200", typed=RUN + "\n")
        self.refuses(result, "--approve-spend")
        self.assertEqual(result[2], "", "it asked AWS something")

    def test_refuses(self):
        now = time.time()
        report, guard = self.world["report"], self.world["guard"]
        for name, change, why in [
            ("another account", {"account": "999999999999"}, "another account"),
            ("no switch", {"guard": {}}, "Run arm.sh first"),
            ("too long", {"guard": {**guard, "expires_at": utc(now + 6.2 * 3600)}}, "more than 6 hours"),
            ("too short", {"guard": {**guard, "expires_at": utc(now + 1800)}}, "less than an hour"),
            ("over", {"guard": {**guard, "expires_at": utc(now - 60)}}, "less than an hour"),
            ("switch for another run", {"report": {**report, "run_id": "r01010000"}}, "dead-man switch does not work"),
            ("switch for another time", {"report": {**report, "expires_at": utc(now)}}, "dead-man switch does not work"),
            ("switch that cannot look", {"report": {**report, "errors": ["databases: denied"]}}, "dead-man switch does not work"),
            ("switch that fails", {"invoke": {"FunctionError": "Unhandled"}}, "dead-man switch does not work"),
            ("switch without a clock", {"schedule": "DISABLED"}, "dead-man switch does not work"),
            ("clock of the time before", {"clock": "r01010000"}, "dead-man switch does not work"),
            ("no room for disks", {"disks": 1.0}, "GB of gp3 disks, and the account may use 1.0 TiB"),
            ("no images", {"images": []}, "images.env is not in the bucket"),
            ("one image missing", {"images": IMAGES[:-1]}, "bin/jmx-exporter.jar is not in the bucket"),
            ("no archive for the bookies", {"images": [i for i in IMAGES if "bookie" not in i]}, "bookie.tar.gz is not in the bucket"),
            ("small quota", {"quota": 5.0}, "needs 200 vCPUs, and the account may use 5"),
            ("one vCPU too few", {"quota": 199.0}, "needs 200 vCPUs, and the account may use 199"),
            ("an old run", {"others": [machine("c7g.xlarge")]}, "use 4 of its 200"),
            ("no such machines", {"types": ["m7g.xlarge"]}, "ap-south-1a has no c7g.xlarge"),
            ("the zone lacks a type", {"types": ["c7g.xlarge", "m7g.xlarge", "r7g.xlarge"]}, "ap-south-1a has no m7g.2xlarge"),
            ("no such database", {"offers": 0}, "RDS does not offer PostgreSQL 18.7 on db.r7g.large"),
            ("fixed parameter", {"parameters": PARAMETERS[1:]}, "RDS does not let us set log_min_duration_statement"),
            ("bad plan", {"fails": ["stack plan "]}, ""),
            ("the id is another zone here", {"zone_id": "aps1-az8"}, f"AWS does not say that ap-south-1a is {ZONE_ID}"),
            # Nobody starts a fleet of this size without an answer to these.
            ("AWS does not say what the id is", {"fails": ["describe-availability-zones"]}, "but: nothing"),
            ("no right to see quotas", {"fails": ["service-quotas get-service-quota --service-code ec2"]}, "does not start without knowing it"),
            ("no quota", {"quota": None}, "does not start without knowing it"),
            ("no right to see machines", {"fails": ["CpuOptions"]}, "how many vCPUs other machines use now"),
            ("an unclear answer about machines", {"others": {"Message": "?"}}, "how many vCPUs other machines use now"),
            ("no zones", {"types": []}, "which machines ap-south-1a has"),
            ("no right to see zones", {"fails": ["describe-instance-type-offerings"]}, "which machines ap-south-1a has"),
            ("no versions", {"offers": ""}, "whether it has PostgreSQL 18.7"),
        ]:
            with self.subTest(name):
                before = dict(self.world)
                self.world.update(change)
                self.refuses(self.up(), why)
                self.world = before

    def test_refuses_settings(self):
        for name, change, why in [
            ("no zone", {"PLACEMENT_ZONE": None, "PLACEMENT_ZONE_ID": None}, "Nobody guesses them"),
            ("no id", {"PLACEMENT_ZONE_ID": None}, "Nobody guesses them"),
            ("a zone of another region", {"PLACEMENT_ZONE": "ap-southeast-2a"}, "Nobody guesses them"),
            ("no caps", {f"QUALIFIED_{n}": None for n in ("SERVER_USERS", "WORKER_USERS", "WORKER_SENDS", "WORKER_CALLS")},
             "QUALIFIED_SERVER_USERS QUALIFIED_WORKER_USERS QUALIFIED_WORKER_SENDS QUALIFIED_WORKER_CALLS"),
            ("one cap is a word", {"QUALIFIED_SERVER_USERS": "many"}, "above 0: QUALIFIED_SERVER_USERS."),
            ("one cap is 0", {"QUALIFIED_WORKER_CALLS": "0"}, "above 0: QUALIFIED_WORKER_CALLS."),
            ("a wrong switch for the history", {"KEEP_HISTORY": "yes"}, "KEEP_HISTORY must be true or false"),
            ("a wrong switch for the lanes", {"CHAT_LANES": "1"}, "CHAT_LANES must be true or false"),
            ("too many threads", {"CHAT_THREADS": "5"}, "CHAT_THREADS must be 1 to 4"),
            ("above the most it may cost", {"APPROVED_MAX_COST_USD": "81"}, "more than 80 USD"),
            ("too little is approved", {"APPROVED_MAX_COST_USD": "20"}, "That is more than what is approved"),
        ]:  # fmt: skip
            with self.subTest(name):
                before = self.read("settings.env")
                self.settings(**change)
                self.refuses(self.up(), why)
                self.write("settings.env", before)
        for profile in ("", "pilot", "bk400", "bk200 "):
            with self.subTest(profile=profile):
                self.refuses(self.up(profile=profile), "--profile must be bk300 or bk200")

    def test_a_planned_machine_is_elsewhere_or_missing(self):
        for planned, why in [
            (lambda m: m[4].update(zone="ap-south-1b"), f"would not all be in {ZONE_ID}"),
            (lambda m: m[4].update(zone_id="aps1-az8"), f"would not all be in {ZONE_ID}"),
            (lambda m: m.pop(), "46 machines"),
        ]:
            with self.subTest(why):
                self.fleet("bk200", planned=planned)
                self.refuses(self.up(), why)

    def test_needs_every_price(self):
        traffic = json.loads(self.read("traffic.json"))
        traffic["rates"]["interface-endpoint"]["usd"] = None
        self.write("traffic.json", json.dumps(traffic))
        self.refuses(self.up(), "no price for interface-endpoint")

    def test_goes_on_if_aws_does_not_answer(self):
        for name, change, why in [
            ("no quota for disks", {"disks": "null"}, "how many TiB of gp3 disks"),
            ("no right to see versions", {"fails": ["describe-cache-engine-versions"]}, "whether it has Valkey 9.1"),
            ("no parameters", {"parameters": []}, "which settings of PostgreSQL"),
            ("no right to see parameters", {"fails": ["describe-engine-default-parameters"]}, "which settings of PostgreSQL"),
            ("another address", {"address": "198.51.100.9"}, "Your address is 198.51.100.9"),
            ("too early", {}, "too early for the whole plan"),
        ]:
            with self.subTest(name):
                shutil.rmtree(self.path(".run"), ignore_errors=True)
                before = json.loads(json.dumps(self.world))
                self.world.update(change)
                if name == "too early":
                    self.ends_in(4.5)
                code, text, calls = self.up()
                self.assertEqual(code, 0, text)
                self.assertIn(why, text)
                self.assertLess(text.index("LOOK AT THIS FIRST"), text.index("Type the name"))
                self.assertIn("stack apply", calls)
                self.world = before

    def test_refuses_old_prices(self):
        # The load tool refuses older ones than 14 days.
        for days in (14, -2):
            with self.subTest(days=days):
                self.price_date(time.time() - days * 86400)
                self.refuses(self.up(), "not within the last 13 days")
        self.price_date(time.time() - 12 * 86400)
        code, text, _ = self.up()
        self.assertEqual(code, 0, text)

    def test_refuses_without_the_name(self):
        for typed in ("", "yes\n", "\n"):
            with self.subTest(typed=typed):
                self.refuses(self.up(typed=typed), "")

    def test_counts_half_an_hour_for_the_deletion(self):
        code, text, _ = self.up()  # its end is in 4.95 hours
        self.assertEqual(code, 0, text)
        self.assertIn("bk200 for 5.45 hours", text)

    def test_counts_a_run_that_stopped_halfway(self):
        run = {"run_id": "r12250900", "profile": "bk300", "expires_at": utc(time.time() - 3600), "started": time.time() - 5 * 3600, "bill": {}}
        self.write(".run/runs/r12250900.json", json.dumps(run))  # nobody has noted its end
        code, text, _ = self.up()
        self.assertEqual(code, 0, text)
        want = subprocess.run([self.path("cost.sh"), "bk300", "--hours", "4.5", "--bill", "/dev/stdin", "--total"], input="{}", capture_output=True, text=True, check=True).stdout
        self.assertAlmostEqual(float(re.search(r"Earlier runs: ([\d.]+) USD, of them 0 with bk200", text)[1]), float(want), delta=0.03)

    def test_counts_a_run_from_its_first_call(self):
        run = {"run_id": RUN, "profile": "bk200", "expires_at": self.world["guard"]["expires_at"], "started": time.time() - 3600, "bill": {}}
        self.write(f".run/runs/{RUN}.json", json.dumps(run))
        code, text, _ = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("bk200 for 6.45 hours", text)
        self.assertAlmostEqual(json.loads(self.read(f".run/runs/{RUN}.json"))["started"], run["started"])

    def test_says_when_it_began_and_what_was_spent(self):
        # A stand-in for cost.sh: the sums of the runs before, and of this one.
        self.write("cost.sh", '#!/bin/sh\ncase "$*" in *bill-of-run*) echo 12.5 ;; *) echo "$NOW" ;; esac\n')
        os.chmod(self.path("cost.sh"), 0o755)
        for name, profile in [("r12250900", "bk200"), ("r12250800", "bk300")]:
            self.write(f".run/runs/{name}.json", json.dumps({"profile": profile, "expires_at": utc(0), "started": 0, "bill": {}}))
        self.refuses(self.up(NOW="52.51"), "more than what is approved without the reserve for the cleanup")
        code, text, _ = self.up(NOW="52.50")
        self.assertEqual(code, 0, text)
        self.assertIn("Note: this is above the planned 40 USD. It ends nothing.", text)
        given = json.loads(self.read("stack/run.auto.tfvars.json"))
        self.assertEqual(given["spent"], 12.5)
        began = json.loads(self.read(f".run/runs/{RUN}.json"))["started"]
        self.assertEqual(given["began"], utc(began))
        # The same command again, to go on: it began at the same time.
        code, text, _ = self.up(NOW="27.5")
        self.assertEqual(code, 0, text)
        self.assertNotIn("Note:", text)
        self.assertEqual(json.loads(self.read("stack/run.auto.tfvars.json")), given)

    def test_nothing_starts_without_an_approval(self):
        for change, why in APPROVALS:
            with self.subTest(change):
                self.approve(**change)
                self.refuses(self.up(), why)
        self.approve(runtime="17999")
        self.refuses(self.up(), "APPROVED_MAX_RUNTIME_SECONDS is 17999, and this needs 18000")

    def test_may_take_the_approved_time(self):
        self.ends_in(5.9)
        code, text, _ = self.up()
        self.assertEqual(code, 0, text)
        self.assertIn("Approved: 70 USD, with 5 of them only for the cleanup, and 6 hours.", text)
        given = json.loads(self.read("stack/run.auto.tfvars.json"))["approval"]
        self.assertEqual(given, {
            "soft_budget_usd": 40, "approved_max_cost_usd": 70, "nominal_runtime_seconds": 18000,
            "approved_max_runtime_seconds": 21600, "guaranteed_cleanup_reserve_seconds": 3600, "cleanup_cost_reserve_usd": 5,
        })  # fmt: skip
        self.ends_in(6.1)
        self.refuses(self.up(), "in more than 6 hours")

    def test_only_some_machines_of_others_count(self):
        for others, used in [
            ([machine("c7g.large", run="first", cores=2)], 2),  # first-machines.sh
            ([machine("m5.large", run=None, cores=1)], 1),  # somebody else
            ([machine("r7g.xlarge"), machine("c7g.xlarge")], 8),
            ([], 0),
            ([machine("c7g.xlarge", run=RUN)] * 47, 0),  # up.sh for the second time
            ([machine("c7g.xlarge", spot="spot"), machine("g5g.xlarge")], 0),  # they have quotas of their own
        ]:
            with self.subTest(used=used, others=len(others)):
                self.world["others"] = others
                result = self.up()
                if used:
                    self.refuses(result, f"use {used} of its 200")
                else:
                    self.assertEqual(result[0], 0, result[1])

    def test_does_not_delete_a_run_that_was_there_before(self):
        self.assertEqual(self.up()[0], 0)
        self.world["fails"] = ["describe-subnets"]
        code, text, calls = self.up()
        self.assertNotEqual(code, 0, text)
        self.assertIn("Nothing is deleted, because", text)
        self.assertNotIn("stack destroy", calls)

    def test_deletes_all_of_it_if_something_is_elsewhere(self):
        for name, found, change, why in [
            ("a machine in another zone", lambda m, s: m[3].update(Placement={"AvailabilityZone": "ap-south-1b"}), {}, "zone_id is 'ap-south-1b'"),
            ("a bookie in another zone", lambda m, s: m[24].update(Placement={"AvailabilityZone": "ap-south-1b"}), {}, "bookie-1"),
            ("a subnet in another zone", lambda m, s: s[1].update(AvailabilityZoneId="aps1-az8"), {}, "subnet_zone_id is 'aps1-az8'"),
            ("a machine is missing", lambda m, s: m.pop(), {}, "46 machines"),
            ("PostgreSQL is elsewhere", lambda m, s: None, {"zone": "ap-south-1b"}, "PostgreSQL is not alone in ap-south-1a"),
            ("Valkey is elsewhere", lambda m, s: None, {"cache": "ap-south-1b"}, "Valkey is not one server in ap-south-1a"),
            ("Terraform stopped halfway", lambda m, s: None, {"fails": ["apply"]}, "Not everything could be made"),
            ("AWS does not answer", lambda m, s: None, {"fails": ["describe-subnets"]}, "does not show everything"),
        ]:
            with self.subTest(name):
                shutil.rmtree(self.path(".run"), ignore_errors=True)  # each is the first call
                before = json.loads(json.dumps(self.world))
                self.fleet("bk200", found=found)
                self.world.update(change)
                code, text, calls = self.up()
                self.assertNotEqual(code, 0, text)
                self.assertIn(why, text)
                self.assertIn("everything is deleted now", text)
                self.assertGreater(calls.index("stack destroy"), calls.index("stack apply"))
                self.assertNotIn("The machines need about", text)
                self.world = before

    def test_warns_if_the_switch_misses_something(self):
        for kind in ("instances", "databases", "caches", "endpoints"):
            with self.subTest(kind):
                self.fleet("bk200")
                self.world["after"]["stack apply"]["report"]["found"][kind].pop()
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
        self.assertLess(abs(_seconds(given["expires_at"]) - time.time() - 6 * 3600), 60)

    def test_refuses_without_an_approval(self):
        for change, why in APPROVALS:
            for args in (("--approved",), ("--hours", "2.5")):
                with self.subTest(change, args=args):
                    self.approve(**change)
                    self.refuses(self.script("arm.sh", *args), why)
        self.approve(runtime="17999")
        self.refuses(self.script("arm.sh", "--approved"), "is 17999, and this needs 18000")
        self.approve(runtime="9000")
        self.assertEqual(self.script("arm.sh", "--hours", "2.5")[0], 0)
        self.refuses(self.script("arm.sh", "--hours", "2.51"), "is 9000, and this needs 9036")
        # It must hold whatever is in prices.json.
        prices = json.loads(self.read("prices.json"))
        prices["bk300"]["approval"]["guaranteed_cleanup_reserve_seconds"] = 3599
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
                for script, stack in [(("arm.sh", "--hours", "2"), "guard"), (("up.sh", "--profile", "bk200", "--approve-spend"), "stack")]:
                    code, text, _ = self.script(*script, typed=RUN + "\n")
                    self.assertEqual(code, 0, text)
                    self.assertEqual(json.loads(self.read(f"{stack}/run.auto.tfvars.json"))["permissions_boundary"], want)


class Leftovers(Scripts):
    def test_names_what_is_free(self):
        self.world["free"] = ["chat-load-test-bookie", "chat-load-test-media", "chat-load-test-guard"]
        code, text, calls = self.script("leftovers.sh")
        self.assertEqual(code, 0, text)
        for line in ("Role chat-load-test-bookie (free)", "Login chat-load-test-media (free)", "The dead-man switch and its bucket"):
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
        types = ["c7g.xlarge", "m7g.2xlarge", "m7g.xlarge", "r7g.xlarge"]  # the two fleets have no others
        self.assertEqual(calls.count("run-instances"), len(types))
        self.assertIn("terminate-instances --instance-ids " + " ".join(f"i-{t}" for t in types), calls)

    def test_says_what_was_refused_and_deletes_the_rest(self):
        self.world["refused"] = ["r7g.xlarge"]
        code, text, calls = self.script("first-machines.sh", "--approve-spend")
        self.assertNotEqual(code, 0)
        self.assertIn("Not started, see above: r7g.xlarge", text)
        self.assertIn("terminate-instances --instance-ids i-c7g.xlarge i-m7g.2xlarge i-m7g.xlarge", calls)

    def test_deletes_them_if_it_is_stopped(self):
        self.world["stops"] = "m7g.xlarge"  # the third one
        self.world["left"] = {"describe-instances": "i-m7g.2xlarge\ti-m7g.xlarge"}
        code, text, calls = self.script("first-machines.sh", "--approve-spend")
        self.assertNotEqual(code, 0, text)
        self.assertNotIn("r7g.xlarge", calls)
        self.assertIn("terminate-instances --instance-ids i-c7g.xlarge i-m7g.2xlarge i-m7g.xlarge\n", calls)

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
        run = {"run_id": RUN, "profile": "bk200", "expires_at": self.world["guard"]["expires_at"], "started": started, "bill": {"control/m7g.xlarge": 1}}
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
        run = {"run_id": RUN, "profile": "bk200", "expires_at": utc(now - 86400), "started": now - 86400 - 7200, "bill": {}}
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


class Start(Scripts):
    """start.sh: the first look, and then the plan or the deletion."""

    def setUp(self):
        super().setUp()
        self.world.update(self.world["after"].pop("stack apply"))
        run = {"run_id": RUN, "profile": "bk200", "expires_at": self.world["guard"]["expires_at"], "started": time.time() - 1800, "bill": {"control/m7g.xlarge": 1}}
        self.write(f".run/runs/{RUN}.json", json.dumps(run))
        self.write(".run/ssh_config", "")

    def start(self, *args):
        return self.script("start.sh", *args, PAUSE="0")

    def deletes(self, why):
        code, text, calls = self.start()
        self.assertNotEqual(code, 0, text)
        self.assertIn(why, text)
        self.assertIn("Everything is deleted now", text)
        self.assertIn("Nothing of the run", text)
        self.assertIn('{"mode":"delete"}', calls)
        self.assertIn("stack destroy", calls)
        self.assertNotIn("control test.sh", calls)
        return calls

    def test_the_plan_starts_after_the_first_look(self):
        code, text, calls = self.start()
        self.assertEqual(code, 0, text)
        self.assertLess(calls.index("get-schedule"), calls.index("control first-look.sh"))
        self.assertLess(calls.index("control first-look.sh"), calls.index("control test.sh"))
        self.assertNotIn("destroy", calls)
        # The second call must not touch a plan that runs, whatever it finds.
        self.world.update(ssh=1, schedule="DISABLED")
        code, text, calls = self.start()
        self.assertNotEqual(code, 0)
        self.assertIn("was started already", text)
        self.assertNotIn("destroy", calls)
        self.assertNotIn("ssh ", calls)

    def test_deletes_everything_if_the_look_fails(self):
        self.world["ssh"] = {"control first-look.sh": 1}
        calls = self.deletes("The first look has failed")
        self.assertEqual(calls.count("control first-look.sh"), 1)
        self.assertLess(calls.index("start load-upload"), calls.index('{"mode":"delete"}'))

    def test_deletes_everything_without_the_switch(self):
        for name, change in [("off", {"schedule": "DISABLED"}), ("another run", {"clock": "r01010000"}), ("no answer", {"invoke": {"FunctionError": "Unhandled"}})]:
            with self.subTest(name):
                world, run = json.loads(json.dumps(self.world)), self.read(f".run/runs/{RUN}.json")
                self.world.update(change)
                if name == "no answer":  # then only Terraform can delete
                    code, text, calls = self.start()
                    self.assertNotEqual(code, 0)
                    self.assertIn("stack destroy", calls)
                else:
                    calls = self.deletes("THE DEAD-MAN SWITCH IS NOT SET FOR THIS RUN")
                self.assertNotIn("control first-look.sh", calls)
                self.world = world
                self.write(f".run/runs/{RUN}.json", run)

    def test_deletes_everything_if_the_switch_misses_a_machine(self):
        self.world["report"]["found"]["instances"] = ["i-0"]
        self.deletes("sees 1 machines")

    def test_a_broken_connection_is_not_a_failure(self):
        self.world["ssh"] = {"control first-look.sh": 255}
        self.world["after"]["control first-look.sh"] = {"ssh": 0}
        code, text, calls = self.start()
        self.assertEqual(code, 0, text)
        self.assertEqual(calls.count("control first-look.sh"), 2)
        self.assertNotIn("destroy", calls)

    def test_deletes_everything_if_the_connection_stays_away(self):
        self.world["ssh"] = {"control first-look.sh": 255}
        self.assertEqual(self.deletes("The first look has failed").count("control first-look.sh"), 10)

    def test_says_so_if_it_cannot_delete(self):
        self.world["ssh"] = {"control first-look.sh": 1}
        self.world["left"] = {"describe-db-instances": "chat-load-test-1"}
        self.world["after"]["stack destroy"].pop("left")
        code, text, _ = self.start()
        self.assertNotEqual(code, 0)
        self.assertIn("NOT EVERYTHING IS DELETED", text)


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
        self.assertEqual([float(n) for n in re.findall(r"[\d.]+", row)], [hours[p] for p in ("bk300", "bk200")])
        day = re.search(r"\*\*The day itself\*\*.*?arm\.sh --hours ([\d.]+)", text)[1]
        self.assertEqual(float(day), hours["bk300"])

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
                    nothing = float(self.cost("bk200", "--hours", str(hours), "--bill", bill.name, "--total"))
                    bill.seek(0)
                    bill.truncate()
                    json.dump(ids, bill)
                    bill.flush()
                    got = float(self.cost("bk200", "--hours", str(hours), "--bill", bill.name, "--total"))
                    self.assertAlmostEqual(got - nothing, want * 1.18, delta=0.011)


def _seconds(text):
    import calendar

    return calendar.timegm(time.strptime(text, "%Y-%m-%dT%H:%M:%SZ"))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in ("aws", "terraform", "ssh", "curl"):
        sys.exit(stand_in(sys.argv[1], sys.argv[2:]))
    unittest.main()
