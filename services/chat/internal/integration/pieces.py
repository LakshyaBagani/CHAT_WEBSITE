#!/usr/bin/env python3
"""What does one call cost Cassandra? pieces.py <folder with pieces.jsonl>

The processor time of the three servers together, less what they use without any call. Writes pieces.json and a table."""
import collections, json, pathlib, statistics, sys
import cost

COLUMNS = [("shared", (cost.SHARED,)), ("clients", ("network to clients",)), ("nodes", ("messages between nodes",)), ("log", ("commit log",)),
           ("flush", ("flush",)), ("compact", ("compaction",)), ("GC", ("garbage collection",)), ("JIT", ("compiler of Java",))]


def main():
    folder, runs = pathlib.Path(sys.argv[1]), []
    for text in open(folder / "pieces.jsonl"):
        p = json.loads(text)
        a, b = ({n: {"parsed": cost.parse(raw)} for n, raw in p[k].items()} for k in ("before", "after"))
        grown = cost.between(a, b)
        if grown is None:
            print("no counters:", p["round"], p["piece"])
            continue
        runs.append(p | {"process": grown[0]["process"], "kinds": grown[1]})
    idle = [r for r in runs if r["piece"].startswith("nothing")]
    fixed = statistics.fmean(r["process"] / r["seconds"] for r in idle)
    kinds = {k: statistics.fmean(r["kinds"][k] / r["seconds"] for r in idle) for _, names in COLUMNS for k in names}
    out = collections.defaultdict(list)
    for r in runs:
        if r["calls"]:
            one = lambda used, base: 1000 * (used - base * r["seconds"]) / r["calls"]
            out[r["piece"], r["rate"]].append({"ms": one(r["process"], fixed), "p50": r["p50"], "p99": r["p99"], "failed": r["failed"], "calls": r["calls"]}
                                              | {n: sum(one(r["kinds"][k], kinds[k]) for k in names) for n, names in COLUMNS})
    print(f"without calls: {fixed:.3f} processors ({min(r['process'] / r['seconds'] for r in idle):.3f} to {max(r['process'] / r['seconds'] for r in idle):.3f})")
    print(f"{'ms of processor time a call':30} {'rate':>5} {'ms':>7} {'lowest':>7} {'highest':>7}" + "".join(f"{n:>8}" for n, _ in COLUMNS) + "     p50     p99  failed")
    for (name, rate), got in out.items():
        mean = {k: statistics.fmean(g[k] for g in got) for k in got[0]}
        print(f"{name:30} {rate:5} {mean['ms']:7.3f} {min(g['ms'] for g in got):7.3f} {max(g['ms'] for g in got):7.3f}" + "".join(f"{mean[n]:8.3f}" for n, _ in COLUMNS)
              + f" {mean['p50']:7.1f} {mean['p99']:7.1f} {sum(g['failed'] for g in got):7}")
    (folder / "pieces.json").write_text(json.dumps({"idle": fixed, "pieces": {f"{n} {r}": g for (n, r), g in out.items()}}, indent=1))


main()
