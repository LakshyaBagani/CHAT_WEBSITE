"""Runs test.sh and upload.sh with stand-ins for the programs of the control host.

    python3 -m unittest scripts_test
"""

import fnmatch
import os
import re
import shutil
import subprocess
import tempfile
import time
import unittest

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
            text = f.read().replace("/var/lib/load", self.data)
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

    def test_the_result_of_the_run_counts(self):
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
        for name in ("run.json", "runs/0/report.md", "prometheus/wal/1", "prometheus/snapshots/1/index", "export.json"):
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


if __name__ == "__main__":
    unittest.main()
