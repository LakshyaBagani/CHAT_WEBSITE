#!/usr/bin/env python3
"""What does a message cost Cassandra? cost.py <folder of a run with COMPARE_RATES>

Uses only the counters at both ends of each load (edges.jsonl.gz). Writes cost.csv, cost.json, and a short table.
All numbers are sums over the three servers. "Processors" is seconds of processor time in a second.
"""
import collections, csv, gzip, json, pathlib, statistics, sys

# The stages in SHARED use the same threads, which change their names with the work. The counters of a thread
# cannot tell them apart. Only samples of its stack can.
SHARED = "statements, writes, conditional writes, reads (shared threads)"
KINDS = [(SHARED, ("MutationStage", "ReadStage", "Native-Transpor", "RequestResponse", "SharedPool", "CounterMutation", "ViewMutation", "PaxosRepair", "ImmediateStage")),
         ("network to clients", ("epollEventLoop", "nioEventLoop")),
         ("messages between nodes", ("Messaging",)),
         ("commit log", ("COMMIT-LOG", "PERIODIC-COMMIT", "GROUP-COMMIT", "BATCH-COMMIT")),
         ("flush", ("MemtableFlush", "MemtablePost", "MemtableReclaim", "PerDiskMemtable", "NativePoolClean", "SlabPoolCleaner")),
         ("compaction", ("CompactionExec", "ValidationExec", "SecondaryIndex")),
         ("garbage collection", ("G1 ", "GC ", "VM Thread", "VM Periodic", "Reference Hand", "Finalizer")),
         ("compiler of Java", ("C1 Compiler", "C2 Compiler", "Sweeper"))]
OTHER = "all else"


def kind(name):
    return next((k for k, starts in KINDS if name.startswith(starts)), OTHER)


def parse(raw):
    """The counters of one server in seconds, its threads as id to (name, seconds), and the times of the fixed work in ms."""
    out, threads, work, inside = {}, {}, [], False
    for line in raw.splitlines():
        f = line.split()
        if line in ("threads", "end"):
            inside = line == "threads"
        elif line.startswith("work "):
            work.append(float(f[1]))
        elif ")" in line:
            name, rest = line[line.index("(") + 1:line.rindex(")")], line[line.rindex(")") + 2:].split()
            user, system = int(rest[11]) / 100, int(rest[12]) / 100
            if inside:
                threads[f[0], rest[19]] = (name, user + system)
            else:
                out["process"], out["process_user"], out["process_system"], out["started"] = user + system, user, system, rest[19]
        elif len(f) == 2 and f[0].endswith("_usec"):
            out[f[0][:-5]] = int(f[1]) / 1e6
        elif len(f) == 2 and "uptime" not in out:
            out["uptime"] = float(f[0])
    return out, threads, work


def between(a, b):
    """The growth from edge a to edge b, summed over the servers; None if something is missing."""
    if not a or not b or set(a) != set(b) or len(a) != 3:
        return None
    total, kinds, names = collections.Counter(), collections.Counter(), collections.Counter()
    for node in a:
        (old, old_threads, _), (new, new_threads, _) = a[node]["parsed"], b[node]["parsed"]
        if not old_threads or not new_threads or old.get("started") != new.get("started") or not {"usage", "process", "uptime"} <= old.keys() & new.keys():
            return None
        for k in old.keys() - {"started"}:
            total[k] += new[k] - old[k]
        for id_, (name, seconds) in new_threads.items():
            grown = seconds - old_threads.get(id_, ("", 0))[1]
            kinds[kind(name)] += grown
            names[name] += grown
        kinds["threads that ended"] += new["process"] - old["process"] - sum(new_threads[i][1] - old_threads.get(i, ("", 0))[1] for i in new_threads)
    total["seconds"] = total.pop("uptime") / 3
    kinds["docker exec of the recorder"] = total["usage"] - total["process"]
    return total, kinds, names


def line(points):
    """Least squares: base, slope, residuals."""
    xs, ys = zip(*points)
    mx, my = statistics.fmean(xs), statistics.fmean(ys)
    slope = sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x in xs)
    return my - slope * mx, slope, [y - my - slope * (x - mx) for x, y in points]


def main():
    folder = pathlib.Path(sys.argv[1])
    edges = collections.defaultdict(dict)
    with gzip.open(folder / "edges.jsonl.gz", "rt") as f:
        try:
            for text in f:
                e = json.loads(text)
                e["parsed"] = parse(e["raw"])
                edges[e["round"], e["load"], e["edge"]][e["node"]] = e
        except (EOFError, ValueError):
            print("the file of the edges ends in the middle")
    others = []
    with gzip.open(folder / "samples.jsonl.gz", "rt") as f:
        try:
            for text in f:
                s = json.loads(text)
                if s["from"] in ("mac", "containers"):
                    others.append((s["at"], s["from"], (s.get("values") or {}).get("others.cpu")))
        except (EOFError, ValueError):
            pass
    loads, windows = [json.loads(l) for l in open(folder / "loads.jsonl")], []
    for l in loads:
        name, r = l["load"]["name"], l["round"]
        start, end = edges.get((r, name, "start")), edges.get((r, name, "end"))
        if not start:
            continue
        w = {"round": r, "load": name, "asked": (l["load"].get("steps") or [{"rate": 0}])[0]["rate"], "most": l["load"]["senders"] > 0, "invalid": [], "unhealthy": []}
        windows.append(w)
        grown = between(start, end)
        noise = 0
        for source in ("mac", "containers"):
            seen = [(at, v) for at, s, v in others if s == source and l["counted"] <= at <= l["ended"] and v is not None]
            if len(seen) < 2:
                w["invalid"].append(f"others in {source} are unknown")
            else:
                noise += (seen[-1][1] - seen[0][1]) / (seen[-1][0] - seen[0][0]) * 1000
        w["others"] = noise
        if noise > 1.5:
            w["invalid"].append("others used more than 1.5 processors")
        if not grown:
            w["invalid"].append("a counter is missing")
            continue
        total, kinds, names = grown
        t0, t1 = (next(iter(e.values()))["traffic"] for e in (start, end))
        did = {k: t1.get(k, 0) - t0.get(k, 0) for k in t1}
        s = w["seconds"] = total["seconds"]
        w["messages"], w["rate"], w["cpu_seconds"] = did["saved"], did["saved"] / s, total["usage"]
        w["processors"] = total["usage"] / s
        w["ms"] = 1000 * total["usage"] / did["saved"] if did["saved"] else None
        w["user"], w["system"], w["throttled"] = total["user"] / s, total["system"] / s, total["throttled"]
        w["kinds"] = {k: v / s for k, v in kinds.items()}
        w["names"] = {k: v / s for k, v in names.most_common(40)}
        w["work_ms"] = [statistics.median(v for e in edge.values() for v in e["parsed"][2]) for edge in (start, end)]
        w["on_their_way"] = [t0["on_their_way"], t1["on_their_way"]]
        if did["refused"] + did["failed"] > 0:
            w["invalid"].append(f"{did['refused'] + did['failed']:.0f} messages were refused")
        if not w["most"] and w["asked"] and w["rate"] < .97 * w["asked"]:
            w["unhealthy"].append("slower than asked")
        if t1["on_their_way"] > max(20, 5 * w["rate"]):
            w["unhealthy"].append("more than 5 s of messages are on their way")
        if l.get("broke"):
            w["unhealthy"].append("it broke")
        if w["most"]:
            w["unhealthy"].append("at its limit")
    rounds = {}
    for r in dict.fromkeys(w["round"] for w in windows):
        good = [w for w in windows if w["round"] == r and w["load"].startswith("mix ") and not w["invalid"] and not w["unhealthy"]]
        out = rounds[r] = {}
        if len(good) >= 3:
            base, slope, left = line([(w["rate"], w["processors"]) for w in good])
            out |= {"base": base, "ms": slope * 1000, "residuals": {w["load"]: e for w, e in zip(good, left)}, "to": max(w["rate"] for w in good),
                    "kinds": {k: line([(w["rate"], w["kinds"].get(k, 0)) for w in good])[:2] for k in {k for w in good for k in w["kinds"]}}}
        first, last = edges.get((r, "warm up", "drained")), edges.get((r, "after the stop", "drained"))
        idle = next((w for w in good if w["asked"] == 0), None)
        if (grown := between(first, last)) and idle:
            total = grown[0]
            t0, t1 = (next(iter(e.values()))["traffic"] for e in (first, last))
            n = t1["saved"] - t0["saved"]
            base = idle["processors"] - idle["kinds"]["docker exec of the recorder"]
            out["whole"] = {"messages": n, "seconds": total["seconds"], "cpu_seconds": total["process"], "ms": 1000 * total["process"] / n,
                            "ms_without_connected": 1000 * (total["process"] - base * total["seconds"]) / n, "refused": t1["refused"] + t1["failed"] - t0["refused"] - t0["failed"]}
    (folder / "cost.json").write_text(json.dumps({"windows": windows, "rounds": rounds}, indent=1))
    kinds = [k for k, _ in KINDS] + [OTHER, "threads that ended", "docker exec of the recorder"]
    with open(folder / "cost.csv", "w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["round", "load", "messages", "seconds", "rate", "cpu_seconds", "processors", "ms_a_message", "user", "system", "throttled_s", "others", "fixed_work_start_ms", "fixed_work_end_ms", *kinds, "invalid", "unhealthy"])
        for w in windows:
            if "kinds" in w:
                out.writerow([w["round"], w["load"], *(f"{w[k]:.5g}" if w[k] is not None else "" for k in ("messages", "seconds", "rate", "cpu_seconds", "processors", "ms", "user", "system", "throttled", "others")),
                              *(f"{v:.4g}" for v in w["work_ms"]), *(f"{w['kinds'].get(k, 0):.4g}" for k in kinds), "; ".join(w["invalid"]), "; ".join(w["unhealthy"])])
    for w in windows:
        if "kinds" in w:
            print(f"{w['round']} {w['load']:28} n {w['messages']:6.0f} {w['rate']:6.1f}/s cpu {w['cpu_seconds']:6.1f}s = {w['processors']:5.3f} p {w['ms'] or 0:6.2f} ms  work {w['work_ms'][0]:.1f}/{w['work_ms'][1]:.1f} others {w['others']:.2f}", *w["invalid"], *w["unhealthy"], sep=" | ")
        else:
            print(w["round"], w["load"], w["invalid"])
    for r, o in rounds.items():
        if "ms" in o:
            print(f"{r}: base {o['base']:.3f} p + {o['ms']:.2f} ms a message, to {o['to']:.0f}/s, residuals " + " ".join(f"{k[4:]}:{v:+.3f}" for k, v in o["residuals"].items()))
        if "whole" in o:
            print("   whole round", {k: round(v, 2) for k, v in o["whole"].items()})
    print("\nkind: processors at 0 / cost of one more message in ms, mean over the rounds with a line")
    fits = [o["kinds"] for o in rounds.values() if "kinds" in o]
    for k in kinds if fits and any(w.get("load") == "mix 0" and "kinds" in w for w in windows) else []:
        idle = [w["kinds"].get(k, 0) for w in windows if w.get("load") == "mix 0" and "kinds" in w]
        slopes = [1000 * f.get(k, (0, 0))[1] for f in fits]
        print(f"  {k:64} {statistics.fmean(idle):.3f}  {statistics.fmean(slopes):6.2f}  ({min(slopes):.2f} to {max(slopes):.2f})")


if __name__ == "__main__":
    main()
