#!/usr/bin/env python3
"""Counts the samples of Java Flight Recorder: profile.py <folder of a run with COMPARE_RATES and recordings>

The recordings must be there as text, made with
  jfr print --events jdk.ExecutionSample --stack-depth 64 cassandra-1.jfr | gzip > cassandra-1.txt.gz
Every sample belongs to the first kind of work whose name is in its stack. Writes profile.json and a short table.
Garbage collection and the compiler of Java are no Java code: only cost.py sees them.
"""
import collections, datetime, gzip, json, pathlib, sys

KINDS = [("the recorder's own queries", ("db.virtual.",)),
         ("conditional writes", ("service.paxos.",)),
         ("commit log", ("db.commitlog.",)),
         ("compaction", ("db.compaction.",)),
         ("flush", ("db.memtable.Flushing", "ColumnFamilyStore$Flush", "ColumnFamilyStore$PostFlush")),
         ("reads on a copy", ("ReadCommandVerbHandler", "ReadCommand.executeLocally", "LocalReadRunnable")),
         ("reads, coordinator", ("StorageProxy.read", "service.reads.", "SelectStatement.execute")),
         ("ordinary writes on a copy", ("MutationVerbHandler", "Mutation.apply", "Keyspace.apply", "db.Keyspace.applyInternal")),
         ("ordinary writes, coordinator", ("ModificationStatement.execute", "BatchStatement.execute", "StorageProxy.mutate")),
         ("answers of other nodes", ("ResponseVerbHandler",)),
         ("other work for a statement", ("transport.Dispatcher", "transport.messages.", "QueryProcessor")),
         ("network to clients", ("cassandra.transport.",)),
         ("messages between nodes", ("cassandra.net.",)),
         ("gossip, metrics, clocks", ("cassandra.gms.", "metrics.", "ScheduledThreadPoolExecutor"))]


def pool(thread):
    return thread.rstrip("0123456789").rstrip("-:#")


def kind(stack, thread):
    for name, marks in KINDS:
        if any(m in frame for frame in stack for m in marks):
            return name
    if thread.startswith("epollEventLoop"):
        return "network to clients"
    if thread.startswith("Messaging"):
        return "messages between nodes"
    return "all else: " + pool(thread)


def samples(path):
    at, thread, stack, inside = 0, "", [], False
    with gzip.open(path, "rt", errors="replace") as f:
        for text in f:
            text = text.strip()
            if text.startswith("startTime ="):
                h, m, s = next(p for p in text.split() if p.count(":") == 2).split(":")
                at = int(h) * 3600 + int(m) * 60 + float(s)
            elif text.startswith("sampledThread ="):
                thread = text.split('"')[1] if '"' in text else "?"
            elif text.startswith("stackTrace = ["):
                stack, inside = [], True
            elif inside and text == "]":
                inside = False
                yield at, thread, stack
            elif inside and text != "...":
                stack.append(text.split("(")[0])


def main():
    folder = pathlib.Path(sys.argv[1])
    windows = {}
    for l in map(json.loads, open(folder / "loads.jsonl")):
        a, b = (datetime.datetime.fromtimestamp(l[k] / 1000, datetime.UTC) for k in ("counted", "ended"))
        windows[l["load"]["name"]] = tuple(t.hour * 3600 + t.minute * 60 + t.second + t.microsecond / 1e6 for t in (a, b))
    counts = {w: collections.Counter() for w in windows}
    leaves, own, pools = ({w: collections.defaultdict(collections.Counter) for w in windows} for _ in range(3))
    for path in sorted(folder.glob("cassandra-*.txt.gz")):
        for at, thread, stack in samples(path):
            for w, (a, b) in windows.items():
                if a <= at <= b and stack:
                    k = kind(stack, thread)
                    counts[w][k] += 1
                    leaves[w][k][stack[0]] += 1
                    pools[w][pool(thread)][k] += 1
                    own[w][k][next((s for s in stack if s.startswith("org.apache.cassandra")), stack[0])] += 1
    out = {w: {"samples": sum(c.values()), "kinds": [{"kind": k, "samples": n, "top_methods": leaves[w][k].most_common(12), "top_cassandra_methods": own[w][k].most_common(12)} for k, n in c.most_common()],
               "threads": {t: dict(c2) for t, c2 in pools[w].items()}} for w, c in counts.items() if c}
    (folder / "profile.json").write_text(json.dumps(out, indent=1))
    for w, o in out.items():
        print(f"\n{w}: {o['samples']} samples")
        for k in o["kinds"][:14]:
            print(f"  {k['samples']:6} {100 * k['samples'] / o['samples']:5.1f}%  {k['kind']}")


main()
