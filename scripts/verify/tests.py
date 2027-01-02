"""Counts the results of "go test -json": tests.py <file>... It fails if a test failed, if
a package did not build, if nothing ran, or if a test was left out that leftout.txt does not
name. Those are printed as LEFT OUT, never as passed."""

import json
import pathlib
import sys


def read(path):
    results, packages, output = {}, {}, {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                e = json.loads(line)
            except ValueError:
                print(line, end="")  # of the go command itself
                continue
            key = (e.get("Package", e.get("ImportPath", "?")), e.get("Test", ""))
            if e["Action"] in ("output", "build-output"):
                output.setdefault(key, []).append(e["Output"])
            elif e["Action"] in ("pass", "fail", "skip", "build-fail"):
                (results if key[1] else packages)[key] = e["Action"]
    return results, packages, output


def main(paths):
    lines = pathlib.Path(__file__).with_name("leftout.txt").read_text(encoding="utf-8").splitlines()
    known = dict(line.split("\t", 1) for line in lines if line)
    bad = 0
    for path in paths:
        results, packages, output = read(path)
        count = {a: sum(r == a for r in results.values()) for a in ("pass", "fail", "skip")}
        # A package without tests is "skip" too.
        broken = [k for k, r in packages.items() if r in ("fail", "build-fail")]
        print(f"{path.rsplit('/', 1)[-1]}: {len(packages)} packages, {len(results)} tests: "
              f"{count['pass']} passed, {count['fail']} failed, {count['skip']} left out")
        for (_, test), r in results.items():
            if r == "skip" and test in known:
                print(f"LEFT OUT  {test}: {known[test]}")
        wrong = [k for k, r in results.items() if r == "fail" or r == "skip" and k[1] not in known] + broken
        for key in wrong[:20]:
            print(f"  {results.get(key, packages.get(key))}: {' '.join(key)}")
            print("".join("    " + o for o in output.get(key, [])[-15:]), end="")
        bad += len(wrong) + (not results)
    sys.exit(bad > 0)


if __name__ == "__main__":
    main(sys.argv[1:])
