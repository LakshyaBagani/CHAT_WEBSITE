"""Runs test.sh and upload.sh with stand-ins for the programs of the control host.

    python3 -m unittest scripts_test
"""

import fnmatch
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
import unittest

import clean

HERE = os.path.dirname(os.path.abspath(__file__))

# Notes how it was called, and fails if that fits to $FAILS.
STAND_IN = """#!/bin/bash
echo "${0##*/} $*" >>"$CALLS"
! [[ "${0##*/} $*" =~ ${FAILS:-^$} ]] || exit 7
"""


class Scripts(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder)
        self.data = os.path.join(self.folder, "load")  # is /var/lib/load here
        for folder in ("bin", "load"):
            os.mkdir(os.path.join(self.folder, folder))
        for tool in ("aws", "curl", "du", "runuser", "systemctl"):
            path = os.path.join(self.folder, "bin", tool)
            with open(path, "w", encoding="utf-8") as f:
                f.write(STAND_IN)
            os.chmod(path, 0o755)

    def file(self, name, minutes_ago=0):
        path = os.path.join(self.data, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write("something")
        at = time.time() - 60 * minutes_ago
        os.utime(path, (at, at))

    def script(self, name, *args, **env):
        """Starts a script; returns its exit code, all it printed, and the calls it made."""
        calls = os.path.join(self.folder, "calls")
        open(calls, "w", encoding="utf-8").close()
        with open(os.path.join(HERE, name), encoding="utf-8") as f:
            text = f.read().replace("/var/lib/load", self.data).replace("/opt/load-test", self.folder)
        done = subprocess.run(
            ["/bin/bash", "-c", text, name, *args],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60, check=False,
            env={"PATH": f"{self.folder}/bin:{os.environ['PATH']}", "CALLS": calls, "UPLOAD_TO": "s3://bucket/evidence", **env},
        )  # fmt: skip
        with open(calls, encoding="utf-8") as f:
            return done.returncode, done.stdout, f.read().splitlines()


class Test(Scripts):
    def test_does_all_steps_in_order(self):
        self.file("export.json", minutes_ago=60)
        code, text, calls = self.script("test.sh", "--service", "-skew", "-reconnect")
        self.assertEqual(code, 0, text)
        self.assertEqual(calls, [
            "aws s3 cp --only-show-errors export.json s3://bucket/evidence/export.json",
            "systemctl start load-upload.timer load-monitor",
            "runuser --user load -- /usr/local/bin/load run -config run.json -skew -reconnect",
            "systemctl stop load-monitor",
            "runuser --user load -- /usr/local/bin/load report -monitor monitor -close .",
        ])  # fmt: skip
        self.assertEqual(os.path.getsize(os.path.join(self.data, "export.json")), 0, "it speaks for an earlier test")

    def test_the_load_ends_before_the_machines(self):
        with open(os.path.join(self.folder, "fleet.json"), "w", encoding="utf-8") as f:
            f.write('{"expires_at": "2026-12-30T12:00:00Z"}')
        _, text, calls = self.script("test.sh", "--service", "-go-on")
        self.assertIn("runuser --user load -- /usr/local/bin/load run -config run.json -expires 2026-12-30T12:00:00Z -go-on", calls, text)

    def test_axes250_needs_an_end(self):
        with open(os.path.join(self.data, "run.json"), "w", encoding="utf-8") as f:
            f.write('{"profile": "axes250"}')
        for fleet in ("{}", "half a fi", '{"expires_at": null}'):
            with self.subTest(fleet), open(os.path.join(self.folder, "fleet.json"), "w", encoding="utf-8") as f:
                f.write(fleet)
                f.flush()
                code, text, calls = self.script("test.sh", "--service")
                self.assertEqual(code, 1, text)
                self.assertIn("when the load must end", text)
                self.assertFalse([call for call in calls if "load run" in call])
        with open(os.path.join(self.folder, "fleet.json"), "w", encoding="utf-8") as f:
            f.write('{"expires_at": "2026-12-30T16:00:00Z"}')
        code, text, calls = self.script("test.sh", "--service")
        self.assertEqual(code, 0, text)
        self.assertIn("runuser --user load -- /usr/local/bin/load run -config run.json -expires 2026-12-30T16:00:00Z", calls)

    def test_says_if_the_load_never_began(self):
        self.file("runs/0/manifest.json", minutes_ago=60)  # of a test before
        code, text, _ = self.script("test.sh", "--service", FAILS="load run")
        self.assertEqual(code, 7, text)
        self.assertIn("THE LOAD NEVER BEGAN", text)
        self.assertNotIn("The next step is export.sh", text)

    def test_the_result_of_the_run_counts(self):
        self.file("runs/1/manifest.json", minutes_ago=-1)  # written in the test
        for fails, want in [("load run", 7), ("load (run|report)", 7), ("load report", 1)]:
            with self.subTest(fails=fails):
                code, text, calls = self.script("test.sh", "--service", FAILS=fails)
                self.assertEqual(code, want, text)
                self.assertIn("systemctl stop load-monitor", calls)
                self.assertIn("The next step is export.sh", text.splitlines()[-1])

    def test_the_early_end_only_reaches_the_program(self):
        # runuser waits for the program. If it gets the signal too, it kills the
        # program after 2 seconds, before there is a result.
        _, _, calls = self.script("test.sh", "--service")
        runuser = next(call for call in calls if " run " in call)
        for file in ("test.sh", "../README.md"):
            with self.subTest(file), open(os.path.join(HERE, file), encoding="utf-8") as f:
                pattern = re.search(r"sudo pkill -f '([^']+)'", f.read()).group(1)
                self.assertRegex(runuser.partition(" -- ")[2], pattern)
                self.assertNotRegex(runuser, pattern)


class Crash(Scripts):
    """The load tool crashes: it is started again with the same run, at most twice."""

    def crashes(self, codes, result=False, manifest=True):
        # The stand-in makes the folder of the run and ends with one code after the other.
        self.file("export.start", minutes_ago=5)
        with open(os.path.join(self.folder, "bin", "runuser"), "a", encoding="utf-8") as f:
            f.write(f"""[[ "$*" = *"load run "* ]] || exit 0
{f'mkdir -p "{self.data}/runs/9" && touch -t 209901010000 "{self.data}/runs/9/manifest.json"' if manifest else ':'}
{f'touch "{self.data}/runs/9/result.json"' if result else ':'}
read -r code <"{self.folder}/codes"
sed 1d "{self.folder}/codes" >"{self.folder}/rest"
mv "{self.folder}/rest" "{self.folder}/codes"
exit "$code"
""")
        with open(os.path.join(self.folder, "codes"), "w", encoding="utf-8") as f:
            f.write("".join(f"{code}\n" for code in codes))
        self.file("runs/0/manifest.json", minutes_ago=60)  # of a test before
        with open(os.path.join(self.folder, "fleet.json"), "w", encoding="utf-8") as f:
            f.write('{"expires_at": "2026-12-30T18:00:00Z"}')
        code, text, calls = self.script("test.sh", "--service", "-go-on")
        return code, text, [call.partition("/load ")[2] for call in calls if "load run" in call], calls

    first = "run -config run.json -expires 2026-12-30T18:00:00Z -go-on"
    again = "run -config run.json -expires 2026-12-30T18:00:00Z -resume runs/9 -go-on"

    def test_goes_on_with_the_same_run(self):
        for codes, want in [([137, 0], 0), ([2, 1], 1), ([134, 139, 0], 0), ([137, 137, 137], 137)]:
            with self.subTest(codes):
                self.tearDownFolder()
                code, text, runs, calls = self.crashes(codes)
                self.assertEqual(code, want, text)
                self.assertEqual(runs, [self.first] + [self.again] * (len(codes) - 1))
                self.assertEqual(sum("load report" in call for call in calls), 1)
                self.assertGreater(calls.index("systemctl stop load-monitor"), max(i for i, call in enumerate(calls) if "load run" in call))

    def tearDownFolder(self):
        self.doCleanups()
        self.setUp()

    def test_not_after_an_end_in_order(self):
        for name, codes, more in [
            ("a good run", [0], {}), ("a run that was not good", [1], {}),
            ("a crash after the result", [137], {"result": True}), ("a crash before the run", [137], {"manifest": False}),
        ]:  # fmt: skip
            with self.subTest(name):
                self.tearDownFolder()
                code, text, runs, _ = self.crashes(codes, **more)
                self.assertEqual((code, runs), (codes[0], [self.first]), text)

    def test_a_longer_reserve_ends_the_load_earlier(self):
        with open(os.path.join(self.data, "budget.json"), "w", encoding="utf-8") as f:
            f.write('{"approval": {"guaranteed_cleanup_reserve_seconds": 5400}}')
        _, text, runs, _ = self.crashes([0])
        self.assertEqual(runs, ["run -config run.json -expires 2026-12-30T17:30:00Z -go-on"], text)

    def test_the_end_of_the_program_does_not_end_the_unit(self):
        with open(os.path.join(HERE, "test.sh"), encoding="utf-8") as f:
            self.assertIn("--property=OOMPolicy=continue", f.read())


class Repair(Scripts):
    """repair.sh with a stand-in for Docker."""

    secret = "Xy12-abcdefgh"

    def setUp(self):
        super().setUp()
        self.kept = os.path.join(self.folder, "kept")
        for tool, text in {
            "flock": "", "sleep": "", "sync": "", "free": "echo Mem: 32000 9000",
            "df": "echo /dev/nvme1n1 320G 100G 220G 32% /var/lib/cassandra",
            "timeout": 'shift; exec "$@"',
            "docker": f"""case "$1" in
  inspect) [ "$DOCKER" != gone ] || {{ echo 'Error: No such object' >&2; exit 1; }}; echo "status=${{DOCKER:-running}} exit=0" ;;
  stats) echo "cpu=1% memory=2GiB" ;;
  logs) echo "connected with {self.secret}"; echo 'text: see you at eight, +49 170 1234567' >&2 ;;
esac""",
        }.items():  # fmt: skip
            path = os.path.join(self.folder, "bin", tool)
            with open(path, "w", encoding="utf-8") as f:
                f.write(STAND_IN + text + "\n")
            os.chmod(path, 0o755)
        for name, text in {"repair.services": "cassandra\nkafka\nchat\n", "secrets/secrets.env": f"PASSWORD={self.secret}\n"}.items():
            os.makedirs(os.path.dirname(os.path.join(self.folder, name)), exist_ok=True)
            with open(os.path.join(self.folder, name), "w", encoding="utf-8") as f:
                f.write(text)
        os.mkdir(os.path.join(self.folder, "hosts"))
        shutil.copy(os.path.join(HERE, "clean.py"), os.path.join(self.folder, "hosts"))

    def script(self, name, *args, **env):
        with open(os.path.join(HERE, name), encoding="utf-8") as f:
            self.assertIn("kept=/var/lib/load-test-repair\n", f.read())
        # /var/lib/load is a part of this path, so it is in the test folder already.
        return super().script(name, *args, **env)

    def docker(self, calls):
        return [call for call in calls if call.startswith("docker")]

    def test_diagnose_changes_nothing(self):
        code, text, calls = self.script("repair.sh", "diagnose", "chat", "case-0001-d")
        self.assertEqual(code, 0, text)
        self.assertEqual([call.split()[1] for call in self.docker(calls)], ["inspect", "stats", "logs"])
        self.assertIn("docker logs --tail 50 chat", calls)
        for part in ("status=running", "memory=2GiB", "/var/lib/cassandra", "Mem:", "connected with [hidden]"):
            self.assertIn(part, text)
        for hidden in (self.secret, "eight", "1234567"):
            self.assertNotIn(hidden, text)

    def test_restart_does_one_container(self):
        for program, seconds in [("chat", 30), ("cassandra", 120), ("kafka", 120)]:
            with self.subTest(program):
                code, text, calls = self.script("repair.sh", "restart", program, f"case-{program}")
                self.assertEqual(code, 0, text)
                self.assertEqual([call for call in self.docker(calls) if " inspect " not in call], [f"docker restart -t {seconds} {program}"])

    def test_a_token_does_something_once(self):
        first = self.script("repair.sh", "restart", "chat", "case-0001-r")
        code, text, calls = self.script("repair.sh", "restart", "chat", "case-0001-r", DOCKER="exited")
        self.assertEqual((code, text), first[:2])
        self.assertEqual(self.docker(calls), [])
        for order in (("restart", "kafka"), ("diagnose", "chat")):
            code, text, calls = self.script("repair.sh", *order, "case-0001-r")
            self.assertEqual((code, self.docker(calls)), (2, []), text)

    def test_nobody_knows_how_a_broken_try_has_ended(self):
        self.script("repair.sh", "restart", "chat", "case-0001-r")
        os.remove(os.path.join(self.data + "-test-repair", "case-0001-r", "code"))  # the machine went off in the middle
        code, text, calls = self.script("repair.sh", "restart", "chat", "case-0001-r")
        self.assertEqual((code, self.docker(calls)), (3, []), text)
        self.assertIn("nobody knows", text)

    def test_says_if_it_did_not_work(self):
        for docker, fails in [("exited", "^$"), ("gone", "^$"), ("running", "^docker restart"), ("running", "^sync")]:
            with self.subTest(docker=docker, fails=fails):
                code, text, calls = self.script("repair.sh", "restart", "chat", f"case-{docker}-{len(fails)}", DOCKER=docker, FAILS=fails)
                self.assertNotEqual(code, 0, text)
                if fails == "^sync" or docker == "gone":  # nothing without its token on the disk
                    self.assertFalse([call for call in calls if "docker restart" in call])

    def test_refuses_everything_else(self):
        good = ["restart", "chat", "case-0001"]
        for args in [
            [], good[:2], [*good, "more"], ["stop", *good[1:]], ["", *good[1:]], ["restart chat", *good[1:]],
            *(["restart", name, "case-0001"] for name in ("", "postgres", "redis", "zookeeper", "chat kafka", "chat;id", "$(id)", "../chat", "-a", "ch.t", "chat\nkafka", "CHAT")),
            *(["restart", "chat", token] for token in ("", "short", "x" * 65, "../../etc", "case 0001", "case-0001;id", "case-0001\n", "CASE-0001", "case_0001", "cäse-0001")),
        ]:  # fmt: skip
            with self.subTest(args):
                code, text, calls = self.script("repair.sh", *args)
                self.assertEqual((code, self.docker(calls)), (2, []), text)
                self.assertIn("refused", text)
        self.assertFalse(os.path.exists(self.data + "-test-repair"))

    def test_boot_gives_each_machine_its_own_list(self):
        with open(os.path.join(HERE, "boot.sh"), encoding="utf-8") as f:
            query = re.search(r"^jq -r --arg role \"\$role\" '(.*)' fleet.json >repair.services$", f.read(), re.MULTILINE)[1]
        way = {"services": {"app": ["chat", "user"], "kafka": ["kafka"]}}
        for repair, role, want in [(way, "app", "chat\nuser\n"), (way, "worker", ""), (way, "control", ""), (None, "app", "")]:
            with self.subTest(role=role, repair=bool(repair)):
                done = subprocess.run(["jq", "-r", "--arg", "role", role, query], input=json.dumps({"repair": repair}), capture_output=True, text=True, check=True)
                self.assertEqual(done.stdout, want)

    def test_there_is_a_container_for_each_name(self):
        with open(os.path.join(HERE, "..", "stack", "repair.tf"), encoding="utf-8") as f:
            block = re.search(r"repairable = \{\n(.*?)\n  \}", f.read(), re.DOTALL)[1]
        roles = {role: re.findall(r'"(\w+)"', names) for role, names in re.findall(r"(\w+)\s*= \[(.*)\]", block)}
        self.assertEqual(sorted(roles), ["app", "cassandra", "kafka", "media"])
        for role, names in roles.items():
            with open(os.path.join(HERE, f"{role}.compose.yaml"), encoding="utf-8") as f:
                self.assertEqual(sorted(names), sorted(re.findall(r"container_name: (\S+)", f.read())), role)


class Clean(unittest.TestCase):
    def test_takes_out_what_must_stay(self):
        jwt = "eyJhbGciOiJFZERTQSJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl"
        for line, gone, stays in [
            ('{"level":"ERROR","msg":"cannot save","err":"timeout","text":"see you","phone":"+491701234567"}', ["see you", "49170"], "level=ERROR msg=cannot save err=timeout and 2 more"),
            ('{"msg":"bad request","err":"unknown \\"hello mum\\" from 491701234567"}', ["hello", "49170"], "msg=bad request"),
            (f"login {jwt} refused", [jwt], "login [hidden] refused"),
            ("postgres://user:pa55word@10.0.3.5/user_db refused", ["pa55word"], "10.0.3.5/user_db refused"),
            ("api_key=abc, otp: 123456, DB_PASSWORD='x y'", ["abc", "123456", "'x"], "api_key=[hidden]"),
            ("Authorization: Bearer abc.def", ["abc.def"], "[hidden]"),
            ("call to +49 (170) 123-4567 failed", ["170", "4567"], "failed"),
            ("body=see you at eight", ["eight"], "body=[hidden]"),
            ('WARN could not read "see you at eight', ["eight"], "WARN could not read"),
            ("the value hunter2-hunter2 is wrong", ["hunter2"], "the value [hidden] is wrong"),
            ("INFO  [main] 2026-12-30 10:00:00,123 Flushing 12345 rows of 8388608 bytes", [], "Flushing 12345 rows of 8388608 bytes"),
        ]:  # fmt: skip
            with self.subTest(line):
                got = clean.clean(line, ["hunter2-hunter2"])
                self.assertIn(stays, got)
                for word in gone:
                    self.assertNotIn(word, got)

    def test_50_lines_fit_into_an_answer(self):
        self.assertLessEqual(50 * (len(clean.clean("a b " * 9999, [])) + 1), 24000 - 5000)


class Live(Scripts):
    def test_shows_the_newest_run(self):
        os.mkdir(os.path.join(self.data, "runs"))
        code, text, _ = self.script("live.sh", "--once")
        self.assertEqual((code, "has not begun" in text), (1, True), text)

        def lines(name, *all_of_them):
            with open(os.path.join(self.data, name), "w", encoding="utf-8") as f:
                f.writelines(line if isinstance(line, str) else json.dumps(line) + "\n" for line in all_of_them)

        numbers = {
            "elapsed_s": 4510, "stage": "users_64000", "users": 63990, "planned_users": 64000, "send_rps": 1280.4, "ack_rps": 1279,
            "ack_p99_ms": 81.2, "direct_p99_ms": 120.1, "group_p99_ms": None, "failure_pct": 0.04, "audio_calls": 100.2, "video_calls": 20,
        }  # fmt: skip
        self.file("runs/0/manifest.json", minutes_ago=60)
        self.file("runs/1/manifest.json")
        lines("runs/1/run.jsonl", numbers, '{"elapsed_s": 45\n')  # and one that nobody can read
        lines("runs/1/decisions.jsonl", {"elapsed_s": 4511.2, "what": "going on although something is wrong", "why": "a full disk"}, {"elapsed_s": 4512, "what": "the last answers"})
        code, text, _ = self.script("live.sh", "--once")
        self.assertEqual(code, 0, text)
        self.assertEqual([line.split() for line in text.splitlines()[2:]], [
            "1:15:10 users_64000 63990 (64000) 1280 1279 81 120 - 0 120".split(),
            "1:15:11 ! going on although something is wrong: a full disk".split(),
            "1:15:12 ! the last answers".split(),
        ])  # fmt: skip


class Upload(Scripts):
    def uploaded(self, call):
        """What "aws s3 sync" takes, if it is called like this."""
        words = call.split()
        without = [words[i + 1] for i, word in enumerate(words) if word == "--exclude"]
        there = [os.path.relpath(os.path.join(folder, f), self.data) for folder, _, files in os.walk(self.data) for f in files]
        return sorted(f for f in there if not any(fnmatch.fnmatch(f, pattern) for pattern in without))

    def setUp(self):
        super().setUp()
        for name in ("runs/1/windows.jsonl", "monitor/monitor.jsonl", "monitor/logs/app/app-1/chat.1.jsonl.zst", "runs/1/result.json"):
            self.file(name)  # the test goes on, so all of them are being written
        for name in ("run.json", "runs/0/report.md", "prometheus/wal/1", "prometheus/snapshots/1/index", "export.json", "runs/1/audit-7/part-0001"):
            self.file(name, minutes_ago=60)

    def test_during_a_test(self):
        code, text, calls = self.script("upload.sh")
        self.assertEqual(code, 0, text)
        aws = [call for call in calls if call.startswith("aws")]
        self.assertEqual(len(aws), 1, aws)  # the marker does not go
        self.assertEqual(self.uploaded(aws[0]), [
            "monitor/logs/app/app-1/chat.1.jsonl.zst", "monitor/monitor.jsonl", "run.json", "runs/0/report.md", "runs/1/windows.jsonl",
        ])  # fmt: skip

    def test_after_a_test(self):
        with open(os.path.join(self.folder, "bin", "curl"), "a", encoding="utf-8") as f:
            f.write(f'mkdir -p "{self.data}/prometheus/snapshots/2"\n')  # as Prometheus does
        one = "aws s3 cp --only-show-errors {0} s3://bucket/evidence/{0}"
        for name, fails, want in [
            ("all is well", "^$", [one.format("prometheus.tar.gz"), one.format("export.json")]),
            ("Prometheus has crashed", "^curl", []),  # and nobody says that everything is there
        ]:
            with self.subTest(name):
                code, text, calls = self.script("upload.sh", "--final", FAILS=fails)
                self.assertEqual(code, 0 if want else 7, text)
                aws = [call for call in calls if call.startswith("aws")]
                self.assertIn("runs/1/result.json", self.uploaded(aws[0]))
                self.assertNotIn("export.json", self.uploaded(aws[0]))
                self.assertEqual(aws[1:], want)


class Boot(unittest.TestCase):
    def test_tries_again(self):
        with open(os.path.join(HERE, "boot.sh"), encoding="utf-8") as f:
            text = f.read()
        again = re.search(r"(?ms)^again\(\) \{.*?^\}$", text).group()
        script = f'set -euo pipefail\nsleep() {{ :; }}\n{again}\nn=0\nwork() {{ n=$((n + 1)); [ $n -ge "$1" ]; }}\nagain work "$1"\necho "after $n"'
        for good_at, code, out in [(1, 0, "after 1\n"), (4, 0, "after 4\n"), (9, 1, "")]:
            with self.subTest(good_at=good_at):
                done = subprocess.run(
                    ["/bin/bash", "-c", script, "boot", str(good_at)],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60, check=False,
                )  # fmt: skip
                self.assertEqual((done.returncode, done.stdout), (code, out), done.stderr)

    def test_everything_from_the_network_is_tried_again(self):
        with open(os.path.join(HERE, "boot.sh"), encoding="utf-8") as f:
            lines = [line.strip() for line in f if not line.lstrip().startswith("#")]
        alone = [line for line in lines if re.search(r"\b(aws s3|dnf install)\b", line) and not re.search(r"\bagain\b", line)]
        # What load_images does, and the wait for the databases, which never ends.
        self.assertEqual([line.split()[0] for line in alone], ["load_images()", "until"])


if __name__ == "__main__":
    unittest.main()
