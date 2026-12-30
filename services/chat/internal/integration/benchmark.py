#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib>=3.10,<4"]
# ///
"""Makes the tables and charts of the comparison: benchmark.py <folder with the raw data>

Writes summary.md and summary.csv (the table for people), results.csv (one number
in each line), comparison.csv (each mode against the original in the same pass)
and charts/*.png and *.svg. A chart without
numbers is left out, and the program says so. It also says which rounds do not
count, and why.
"""
import bisect, collections, csv, datetime, gzip, json, math, pathlib, re, sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Every letter of the test's list of modes. One that is not here would be left out, so main says so.
NAMES = {"A": "original", "B": "split tables", "C": "split, repaired", "D": "journal, no delay", "E": "journal, batched", "F": "journal", "G": "split, 256 calls",
         "P": "original, 128 write threads", "Q": "original, 256 write threads",
         "S": "group log beside", "L": "group log", "H": "journal, history", "K": "group log, history"}
COLORS = dict(zip("ABCDEFGPQSLHK", ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#7c5cd6", "#8a6d3b", "#00b894", "#f2a600", "#f2a600", "#00b894", "#ee7fac", "#257de0"]))  # a mode keeps its color; P and Q never meet C and D
HEAVY, PLAIN = "#257de0", "#f47230"  # conditional and ordinary writes, in all charts about writes
INK, SOFT, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
plt.rcParams.update({"font.family": "sans-serif", "font.size": 9, "text.color": INK, "axes.labelcolor": SOFT, "xtick.color": SOFT,
                     "ytick.color": SOFT, "axes.edgecolor": AXIS, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "axes.grid.axis": "y", "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True, "axes.titlesize": 10,
                     "axes.titleweight": "bold", "axes.titlelocation": "left", "legend.frameon": False, "figure.dpi": 150, "svg.fonttype": "none"})

# What each statement of Chat is. A new store adds its names here.
CONDITIONAL = {"write", "claim"}
ORDINARY = {"write_plain", "set_owner", "drop_plain", "put_hint", "delete_hints", "write_group"}
PERIODIC = {"hints", "ping"}  # reads that come by the clock, not with a message
READS = {"static", "row", "owner", "load_messages", "load_tasks", "load_devices", "load_receipts", "load_finished", "load_progress", "messages", "ticks",
         "load_entries", "plain_entries", "load_plain_tasks", "ids", "ids_in_log", "id_rows", "has_hint",
         "load_group", "load_group_seq", "load_group_progress", "group_after", "group_before"}
LOADING = {"static", "load_messages"}  # reads for a person who is not in memory
PHASES = ("warm up", "nothing", "after the stop")  # without a cost for each message


def grew(old, new):
    """How much a counter has grown. One that falls to less than half belongs to a program that started again, so it
    counts from 0. The processor time of a container can also fall by some microseconds: that is no new start."""
    return new - old if new >= old / 2 else new


class Data:
    def __init__(self, folder):
        self.folder = pathlib.Path(folder)
        self.loads = [json.loads(line) for line in open(self.folder / "loads.jsonl")]
        self.at, self.values = collections.defaultdict(list), collections.defaultdict(list)
        with gzip.open(self.folder / "samples.jsonl.gz", "rt") as f:
            for line in whole(f):
                s = json.loads(line)
                if s.get("values"):
                    self.at[s["from"]].append(s["at"])
                    self.values[s["from"]].append(s["values"])
        self.events = collections.defaultdict(list)
        with gzip.open(self.folder / "events.csv.gz", "rt") as f:
            for e in csv.DictReader(whole(f)):
                self.events[e["round"], e["load"]].append((int(e["at_ms"]), e["kind"], e["class"], e["device"], float(e["ms"])))

        self.pauses, self.compacted = collections.defaultdict(list), collections.defaultdict(list)
        for path in self.folder.glob("pauses_*.log.gz"):
            with gzip.open(path, "rt") as f:
                for line in f:
                    if m := re.match(r"\[([^\]]+)\].* ([\d.]+)ms$", line.strip()):
                        self.pauses[path.name[7:-7]].append((datetime.datetime.fromisoformat(m[1]).timestamp() * 1000, float(m[2])))
        for path in self.folder.glob("compactions_*.csv.gz"):
            with gzip.open(path, "rt") as f:
                for row in csv.DictReader(f):
                    self.compacted[path.name[12:-7]].append((int(row["at_ms"]), int(row["bytes_in"])))

    def window(self, source, start, end):
        """All samples of a source from start to end."""
        at = self.at[source]
        a, b = bisect.bisect_left(at, start), bisect.bisect_right(at, end)
        return at[a:b], self.values[source][a:b]

    def grown(self, source, start, end, want):
        """How much the counters whose name fits have grown, by name, and in how many seconds. What a program that
        started again had counted between the last look and its stop is lost."""
        at, values = self.window(source, start, end)
        if len(at) < 2:
            return {}, math.nan
        sums = {k: 0 for k in values[-1] if want(k)}
        for before, after in zip(values, values[1:]):
            for k, v in after.items():
                if want(k):
                    old = before.get(k, 0)
                    sums[k] = sums.get(k, 0) + grew(old, v)
        return sums, (at[-1] - at[0]) / 1000

    def java(self, load, what):
        """What a load has changed in the JMX beans of all nodes: (name, attribute) to the sum of the differences.
        RecentValues is a list: how many values fell into each bucket since the last look, which was just before the load."""
        total, (old_, new) = {}, load["dumps"]
        for path in self.folder.glob(f"jmx/{new}_*_{what}.json.gz"):
            before, after = beans(path.with_name(path.name.replace(new, old_, 1))), beans(path)
            for name, bean in after.items():
                for key, value in bean.items():
                    if key == "RecentValues":
                        old = total.setdefault((name, key), [0] * len(value))
                        total[name, key] = [a + b for a, b in zip(old, value)]
                    elif key in ("Count", "CollectionCount", "CollectionTime"):
                        total[name, key] = total.get((name, key), 0) + value - before.get(name, {}).get(key, 0)
        return total


def beans(path):
    """The beans of a file, with short names: type=ClientRequest,scope=Write,name=Latency becomes ClientRequest Write Latency."""
    try:
        with gzip.open(path, "rt") as f:
            text = f.read()
        return {" ".join(part.split("=")[1] for part in b["name"].split(":")[1].split(",")): b for b in json.loads(text[text.index("{"):])["beans"]}
    except (OSError, ValueError, KeyError):  # missing or cut off
        return {}


def limits(n):
    """The upper ends of the buckets of a Cassandra histogram: 1, 2, 3 and so on, each 1.2 times the one before."""
    out = [1]
    while len(out) < n:
        out.append(max(out[-1] + 1, math.floor(out[-1] * 1.2 + 0.5)))
    return out


def of_buckets(counts, q):
    """A percentile. It is the end of a bucket, so up to 20% too high."""
    want, sum_ = q * sum(counts), 0
    for end, n in zip(limits(len(counts)), counts):
        sum_ += n
        if n and sum_ >= want:
            return end
    return math.nan


def whole(lines):
    """Lines of a compressed file that may end in the middle, after a crash."""
    try:
        for line in lines:
            if line.endswith("\n"):
                yield line
    except EOFError:
        pass


def percentile(sorted_list, q):
    return sorted_list[min(len(sorted_list) - 1, math.ceil(q * len(sorted_list)) - 1)]


def results(d):
    """Every number of every load as (round, mode, load, metric, value)."""
    rows = []
    for l in d.loads:
        name, mode = l["load"]["name"], l["round"].split()[-1]
        start, end = l["counted"], l["ended"]
        add = lambda metric, value: rows.append((l["round"], mode, name, metric, value))
        sent, seconds = d.grown("traffic", start, end, lambda k: True)
        messages = sent.get("saved", 0)
        add("seconds", seconds)
        for k in ("offered", "saved", "copies"):
            add(k + " a second", sent.get(k, 0) / seconds if seconds == seconds else math.nan)
        for k in ("refused", "failed", "started_late", "twice", "out_of_order", "false_ticks"):
            add(k, l["after"].get(k, 0) - (l.get("before") or {}).get(k, 0))
        add("missing", l["missing"])
        add("until everything is there, s", (l["drained"] - l["ended"]) / 1000)

        for k, n in sorted(sent.items()):
            if k.startswith("tries.") and n:
                add(k, n)
        share, unit = messages, " a message"
        if name.startswith("back after"):  # nobody writes: the cost is that of the messages that were missed
            share, unit = sent.get("copies", 0), " a missed message"
        per = lambda metric, value: add(metric + unit, value / share if share and name not in PHASES else math.nan)
        statements, changed = collections.Counter(), collections.Counter()
        for server in ("chat-1", "chat-2", "chat-3"):
            grown, _ = d.grown(server, start, end, lambda k: k.startswith(("dependency_duration_seconds_count", "chat_cassandra_rows_total")))
            for k, v in grown.items():
                labels = dict(re.findall(r'(\w+)="([^"]*)"', k))
                if k.startswith("chat_cassandra_rows_total"):
                    changed[labels["change"]] += v
                elif labels["dependency"] == "cassandra":
                    statements[labels["operation"]] += v
        if unknown := set(statements) - CONDITIONAL - ORDINARY - PERIODIC - READS:
            sys.exit(f"Chat has statements that this program does not know: {', '.join(sorted(unknown))}. Put them into the right list at its top.")
        for operation, n in sorted(statements.items()):
            per("statement " + operation, n)
        per("conditional writes", sum(n for k, n in statements.items() if k in CONDITIONAL))
        per("ordinary writes", sum(n for k, n in statements.items() if k in ORDINARY))
        add("conditional writes a second", sum(n for k, n in statements.items() if k in CONDITIONAL) / seconds)
        add("ordinary writes a second", sum(n for k, n in statements.items() if k in ORDINARY) / seconds)
        per("waits for the commit log, by statements", sum(n * (4 if k in CONDITIONAL else 1) for k, n in statements.items() if k in CONDITIONAL | ORDINARY))
        per("reads", sum(n for k, n in statements.items() if k in READS))
        add("reads by the clock a second", sum(n for k, n in statements.items() if k in PERIODIC) / seconds)
        for kind, n in changed.items():
            per("rows " + kind, n)

        tables, waits, busy, queue, written = collections.Counter(), {}, [], [], []
        nodes = [s for s in d.at if s.startswith("cassandra-")]
        for node in nodes:
            grown, took = d.grown(node, start, end, lambda k: k.startswith(("write.", "read.", "node.waits.", "node.io.w", "vm.")))
            for k, v in grown.items():
                if k.startswith(("write.", "read.")):
                    tables[k] += v
                elif k == "node.io.wbytes":
                    written.append(v)
                elif k.startswith("node.waits."):
                    add(f"{node} {k[5:]}, share of the time", v / took)
                elif node == nodes[0] and k.startswith("vm."):
                    waits[k] = v / took
            _, values = d.window(node, start, end)
            busy += [v.get("pool.MutationStage.active", 0) for v in values]
            queue += [v.get("pool.MutationStage.pending", 0) for v in values]
        if written:  # by all nodes: commit log, tables and compactions
            add("Cassandra wrote MB a second", sum(written) / 1e6 / seconds)
            per("Cassandra wrote KB", sum(written) / 1e3)
        for k, n in sorted(tables.items()):
            per("rows of storage " + k, n)
        # JMX is read before and after the whole load, so its numbers belong to all messages of it.
        client = d.java(l, "client")
        all_messages, all_seconds = l["after"]["saved"] - (l.get("before") or {}).get("saved", 0), (l["drained"] - l["began"]) / 1000
        by_all = lambda metric, value: add(metric + " a message", value / all_messages if all_messages and name not in PHASES else math.nan)
        count = lambda scope, what="Latency": client.get((f"ClientRequest {scope} {what}", "Count"), 0)
        if client:
            cas = count("CASWrite")
            by_all("conditional writes, by Cassandra", cas)
            by_all("ordinary writes, by Cassandra", count("Write"))
            by_all("reads, by Cassandra", count("Read") - cas)  # each conditional write counts as a read too; with the reads by the clock
            for what, bean in (("refused", "ConditionNotMet"), ("contended", "ContentionHistogram"), ("unfinished before", "UnfinishedCommit"),
                               ("timed out", "Timeouts"), ("unknown", "UnknownResult"), ("without enough nodes", "Unavailables")):
                add(f"conditional writes {what}", count("CASWrite", bean))
            for scope, what in (("CASWrite", "conditional write"), ("Write", "ordinary write"), ("Read", "read")):
                times(add, what, client.get((f"ClientRequest {scope} Latency", "RecentValues"), []))
            for scope in ("Write", "Read"):
                add(f"{scope.lower()}s timed out", count(scope, "Timeouts"))
            log = d.java(l, "commitlog")
            waited = log.get(("CommitLog WaitingOnCommit", "RecentValues"), [])
            add("waits for the commit log, a node and second", sum(waited) / all_seconds / len(nodes))
            by_all("waits for the commit log, all nodes", sum(waited))
            times(add, "wait for the commit log", waited)
            add("dropped messages", sum(v for (_, key), v in d.java(l, "dropped").items() if key == "Count"))
            by_all("reads that repaired a node", sum(v for (bean, key), v in d.java(l, "tables").items() if bean.endswith("ReadRepairRequests") and key == "Count"))
            for (bean, key), v in d.java(l, "tables").items():
                if key == "RecentValues" and bean.endswith("TombstoneScannedHistogram") and sum(v):
                    add(f"tombstones for each read of {bean.split()[2]}, P99", of_buckets(v, .99))
        if waits:
            idle = waits["vm.cpu.idle"] + waits["vm.cpu.iowait"]
            add("processors of the VM in use", sum(v for k, v in waits.items() if k.startswith("vm.cpu.")) - idle)
            add("disk busy, share", waits.get("vm.disk.busy", math.nan))
            add("disk flushes a second", waits.get("vm.disk.flushes", math.nan))
        if busy:
            add("write threads in use, mean", sum(busy) / len(busy))
            add("write threads in use, most", max(busy))
            add("writes that wait for a thread, mean", sum(queue) / len(queue))
            add("writes that wait for a thread, most", max(queue))
        cpu = 0
        for source in ("containers", "mac"):
            grown, took = d.grown(source, start, end, lambda k: k.endswith(".cpu"))
            for k, v in sorted(grown.items()):
                add(f"processors in use, {source} {k[:-4]}", v / took)
                if k.startswith("cassandra"):
                    cpu += v
            _, values = d.window(source, start, end)
            for k in sorted({k for v in values for k in v if k.endswith(".memory")}):
                add(f"memory MB, {source} {k[:-7]}", max(v.get(k, 0) for v in values) / 1e6)
        per("Cassandra processor ms", cpu * 1000)
        add("Cassandra processors in use", cpu / seconds)
        grown, _ = d.grown("kafka", start, end, lambda k: k.startswith("records."))
        per("Kafka records", sum(grown.values()))
        _, values = d.window("kafka", start, end)
        add("Kafka records that wait, most", max((sum(v for k, v in one.items() if k.startswith("lag.")) for one in values), default=math.nan))
        grown, _ = d.grown("redis", start, end, lambda k: k.startswith("keyspace_"))
        per("Redis hits", grown.get("keyspace_hits", 0))
        per("Redis misses", grown.get("keyspace_misses", 0))

        for node in nodes:
            pauses = [ms for at, ms in d.pauses[node] if start <= at <= end]
            add(f"{node} pauses of Java, share of the time", sum(pauses) / 1000 / seconds)
            add(f"{node} longest pause of Java, ms", max(pauses, default=0))
            add(f"{node} compacted MB", sum(b for at, b in d.compacted[node] if start <= at <= end) / 1e6)

        by = collections.defaultdict(list)
        for at, kind, group, device, ms in d.events[l["round"], name]:
            if at >= start:
                by[kind].append(ms)
                if group:
                    by[f"{kind}, {group}"].append(ms)
                if group and device != "phone":
                    by[f"{kind}, {group}, {device}"].append(ms)
        for what, list_ in sorted(by.items()):
            list_.sort()
            for label, q in (("P50", .5), ("P95", .95), ("P99", .99), ("max", 1)):
                add(f"{what} {label} ms", percentile(list_, q))
            add(f"{what} count", len(list_))

    # All that a round has cost, from the first message to the stop, so that nothing that is saved late is forgotten.
    # The people who come back after the stop are not in it.
    for round_ in dict.fromkeys(l["round"] for l in d.loads):
        loads = [l for l in d.loads if l["round"] == round_ and l["load"]["name"] != "back after a restart"]
        whole = "whole climb" if any(l["load"]["name"] == "climb" for l in loads) else "whole round"
        whole_round = lambda metric, value: rows.append((round_, round_.split()[-1], whole, metric, value))
        messages = loads[-1]["after"]["saved"] - loads[0]["before"]["saved"]
        client = d.java({"dumps": [loads[0]["dumps"][0], loads[-1]["dumps"][1]]}, "client")
        if client and messages:
            whole_round("conditional writes a message", client.get(("ClientRequest CASWrite Latency", "Count"), 0) / messages)
            whole_round("ordinary writes a message", client.get(("ClientRequest Write Latency", "Count"), 0) / messages)
        whole_round("messages", messages)
        for table in ("task_hints", "plain_tasks"):
            if (left := loads[-1]["after"].get("left." + table)) is not None:
                whole_round(f"rows left in {table}", left)
        start, end = loads[0]["began"], loads[-1]["drained"]
        sent, seconds = d.grown("traffic", start, end, lambda k: k == "saved")
        for node in sorted(s for s in d.at if s.startswith("cassandra-")):
            grown, _ = d.grown(node, start, end, lambda k: k.startswith("write."))
            for k, v in sorted(grown.items()):
                rows.append((round_, round_.split()[-1], whole, f"{node} {k} a message", v / sent["saved"] if sent.get("saved") else math.nan))
    return rows


def times(add, what, buckets):
    """The percentiles of a histogram in microseconds, as ms."""
    if sum(buckets):
        for label, q in (("P50", .5), ("P95", .95), ("P99", .99), ("max", 1)):
            add(f"{what} {label} ms", of_buckets(buckets, q) / 1000)


def save(fig, folder, name):
    folder.mkdir(exist_ok=True)
    for kind in ("png", "svg"):
        fig.savefig(folder / f"{name}.{kind}", bbox_inches="tight")
    plt.close(fig)
    print("chart", folder / f"{name}.png")


def head(fig, title, handles=(), labels=()):
    """Title and legend above the panels, at the same distance for every size."""
    wide, high = fig.get_size_inches()
    space = 0.75 if handles else 0.4  # inches
    fig.tight_layout(rect=(0, 0, 1, 1 - space / high))
    fig.text(0.1 / wide, 1 - 0.05 / high, title, ha="left", va="top", fontsize=12, fontweight="bold")
    if handles:
        fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(0.02 / wide, 1 - 0.3 / high), ncols=5, borderaxespad=0.2)


def table(rows):
    """(mode, load, metric) to the values of all rounds."""
    t = collections.defaultdict(list)
    for _, mode, load, metric, value in rows:
        if value == value:
            t[mode, load, metric].append(value)
    return t


mean = lambda v: sum(v) / len(v)


def writes(t, folder):
    """Conditional and ordinary writes for each message: one panel for each load, one bar for each mode."""
    loads = [l for l in dict.fromkeys(k[1] for k in t) if any((m, l, "conditional writes a message") in t for m in NAMES) and l not in PHASES]
    if not loads:
        return print("no numbers for the writes")
    wide = min(4, len(loads))
    fig, axes = plt.subplots(math.ceil(len(loads) / wide), wide, figsize=(2.9 * wide, .75 + 2.6 * math.ceil(len(loads) / wide)), squeeze=False)
    for ax, load in zip(axes.flat, loads):
        shown = [m for m in NAMES if (m, load, "conditional writes a message") in t]
        for x, m in enumerate(shown):
            heavy, plain = mean(t[m, load, "conditional writes a message"]), mean(t.get((m, load, "ordinary writes a message"), [0]))
            ax.bar(x, heavy, .5, color=HEAVY)
            ax.bar(x, plain, .5, bottom=heavy, color=PLAIN, edgecolor="white", linewidth=1.5)
            ax.annotate(f"{heavy:.1f} + {plain:.1f}", (x, heavy + plain), (0, 3), textcoords="offset points", ha="center", fontsize=8, color=INK)
            for v in t[m, load, "conditional writes a message"]:  # each round is a small dot: this shows the noise
                ax.plot(x, v, "o", ms=3, color=INK, mec="white", mew=.6)
        ax.set_xticks(range(len(shown)), [NAMES[m].replace(", ", ",\n").replace(" ", "\n", 1) for m in shown], fontsize=7.5)
        ax.set_title(load)
        ax.margins(y=.16)
    for ax in axes.flat[len(loads):]:
        ax.set_visible(False)
    head(fig, "Writes to Cassandra for each message", [plt.Rectangle((0, 0), 1, 1, color=c) for c in (HEAVY, PLAIN)], ["conditional", "ordinary"])
    save(fig, folder, "writes")


def speed(t, folder, kind="single tick"):
    """How long the tick takes at each speed that was reached: one panel for each percentile, one line for each mode."""
    loads = [l for l in ("mix 40", "mix 100", "mix most", "mix", "as much as it can") if any(k[1] == l for k in t)]
    marks = ("P50", "P95", "P99")
    if not any((m, l, f"{kind} P95 ms") in t for m in NAMES for l in loads):
        return print("no numbers for", kind)
    fig, axes = plt.subplots(1, 3, figsize=(9.6, 3.4), sharey=True)
    for ax, mark in zip(axes, marks):
        for m in NAMES:
            points = sorted((mean(t[m, l, "saved a second"]), mean(t[m, l, f"{kind} {mark} ms"])) for l in loads if (m, l, f"{kind} {mark} ms") in t)
            if points:
                ax.plot(*zip(*points), "-o", color=COLORS[m], lw=2, ms=6, mec="white", mew=1.2, label=NAMES[m])
        ax.set_title(mark)
        ax.set_xlabel("messages saved a second")
        ax.set_xlim(left=0)
    axes[0].set_ylim(bottom=0)  # only now: a limit that is set earlier cuts off the later panels
    axes[0].set_ylabel("ms")
    head(fig, f"{kind.capitalize()}: time against speed", *axes[0].get_legend_handles_labels())
    save(fig, folder, "speed-" + kind.replace(" ", "-"))


def timeline(d, folder, round_):
    """One round over time: traffic, writes, processors, write threads, and what is on its way."""
    loads = [l for l in d.loads if l["round"] == round_]
    start, end = loads[0]["began"], loads[-1]["drained"]
    minute = lambda ms: (ms - start) / 60000

    def rate(source, want):
        at, values = d.window(source, start, end)
        sums = [sum(v for k, v in one.items() if want(k)) for one in values]
        x = [minute(b) for b in at[1:]]
        return x, [max(0, (b - a) / (t2 - t1) * 1000) for a, b, t1, t2 in zip(sums, sums[1:], at, at[1:])]

    def level(source, want):
        at, values = d.window(source, start, end)
        return [minute(a) for a in at], [sum(v for k, v in one.items() if want(k)) for one in values]

    def ticks(q):
        slots = collections.defaultdict(list)
        for l in loads:
            for at, kind, _, _, ms in d.events[round_, l["load"]["name"]]:
                if kind == "single tick":
                    slots[at // 5000].append(ms)
        x, y = [], []
        for slot in sorted(slots):
            if x and slot * 5000 + 2500 - (x[-1] * 60000 + start) > 15000:
                x.append(x[-1])  # nobody wrote for a while: the line has a gap
                y.append(math.nan)
            x.append(minute(slot * 5000 + 2500))
            y.append(percentile(sorted(slots[slot]), q))
        return x, y

    panels = [
        ("Connected devices", [("devices", *level("traffic", lambda k: k == "connected"))]),
        ("Messages a second", [("offered", *rate("traffic", lambda k: k == "offered")), ("saved", *rate("traffic", lambda k: k == "saved"))]),
        ("Single tick, ms", [("P95", *ticks(.95)), ("P50", *ticks(.5))]),
        ("Processors in use", [("Cassandra", *rate("containers", lambda k: k.startswith("cassandra") and k.endswith(".cpu"))),
                               ("Kafka", *rate("containers", lambda k: k.startswith("kafka") and k.endswith(".cpu"))),
                               ("Chat", *rate("mac", lambda k: k.startswith("chat") and k.endswith(".cpu")))]),
        ("Write threads of Cassandra node 1", [("in use", *level("cassandra-1", lambda k: k == "pool.MutationStage.active")),
                                               ("waiting", *level("cassandra-1", lambda k: k == "pool.MutationStage.pending"))]),
        ("Memory, GB", [("Cassandra", *(lambda x, y: (x, [v / 1e9 for v in y]))(*level("containers", lambda k: k.startswith("cassandra") and k.endswith(".memory")))),
                        ("Chat", *(lambda x, y: (x, [v / 1e9 for v in y]))(*level("mac", lambda k: k.startswith("chat") and k.endswith(".memory"))))]),
        ("Not everywhere yet: messages, and Kafka records", [("messages", *level("traffic", lambda k: k == "on_their_way")),
                                                               ("records", *level("kafka", lambda k: k.startswith("lag.")))]),
    ]
    fig, axes = plt.subplots(len(panels), 1, figsize=(9.6, 1.75 * len(panels)), sharex=True)
    for ax, (title, lines) in zip(axes, panels):
        for color, (label, x, y) in zip(("#257de0", "#f47230", "#00b894"), lines):
            ax.plot(x, y, color=color, lw=1.6, label=label, solid_joinstyle="round")
        for l in loads:
            ax.axvspan(minute(l["began"]), minute(l["ended"]), color="#f4f4f4", zorder=0, lw=0)
        ax.set_title(title)
        ax.set_ylim(bottom=0)
        ax.legend(loc="upper left", bbox_to_anchor=(1.0, 1.0), fontsize=8)
    for l in loads:
        axes[0].annotate(l["load"]["name"], (minute(l["began"]), 1), xycoords=("data", "axes fraction"), xytext=(2, -2), textcoords="offset points",
                         fontsize=6.5, color=SOFT, va="top", rotation=90 if minute(l["ended"]) - minute(l["began"]) < .5 else 0)
    axes[-1].set_xlabel("minutes")
    head(fig, f"Round {round_}: {NAMES.get(round_.split()[-1], '')}")
    save(fig, folder, "round-" + round_.replace(" ", "-"))


# The goals of test/load/README.md that a message can miss: P99 in ms, by what it is and for whom.
GOALS = {("single tick", "direct"): 250, ("single tick", "group10"): 250, ("single tick", "group100"): 250,
         ("arrives", "direct"): 500, ("arrives", "group10"): 1000, ("arrives", "group100"): 1000}


def first_miss(d, l, wide=10_000):
    """Where a load first misses a goal in three windows after each other, and how full everything was then."""
    events = d.events[l["round"], l["load"]["name"]]
    slots = collections.defaultdict(lambda: collections.defaultdict(list))
    for at, kind, group, _, ms in events:
        slots[(at - l["began"]) // wide][kind, group].append(ms)
    late = lambda slot: [f"{kind}, {group}: P99 {percentile(sorted(slots[slot][kind, group]), .99):.0f} ms" for (kind, group), most in GOALS.items()
                         if len(slots[slot][kind, group]) >= 20 and percentile(sorted(slots[slot][kind, group]), .99) > most]
    for slot in sorted(slots):
        if all(late(slot + i) for i in range(3)):
            start, end = l["began"] + slot * wide, l["began"] + (slot + 3) * wide
            sent, seconds = d.grown("traffic", start, end, lambda k: k in ("offered", "saved"))
            print(f"\n{l['round']} {l['load']['name']}: first miss after {slot * wide / 1000:.0f} s ({', '.join(late(slot))}); "
                  f"offered {sent.get('offered', 0) / seconds:.0f}, saved {sent.get('saved', 0) / seconds:.0f} a second. How full everything was:")
            most = lambda source, key: max((v.get(key, 0) for v in d.window(source, start, end)[1]), default=math.nan)
            for node in sorted(s for s in d.at if s.startswith("cassandra-")):
                values = d.window(node, start, end)[1]
                print(f"  {node}: write threads {sum(v.get('pool.MutationStage.active', 0) for v in values) / max(1, len(values)):.0f} of {most(node, 'pool.MutationStage.limit'):.0f} on average, "
                      f"up to {most(node, 'pool.MutationStage.pending'):.0f} writes waited; at most: read threads {most(node, 'pool.ReadStage.active'):.0f} of {most(node, 'pool.ReadStage.limit'):.0f}; "
                      f"requests {most(node, 'pool.Native-Transport-Requests.active'):.0f} of {most(node, 'pool.Native-Transport-Requests.limit'):.0f}")
            vm, seconds = d.grown("cassandra-1", start, end, lambda k: k.startswith("vm."))
            if vm:
                all_ = sum(v for k, v in vm.items() if k.startswith("vm.cpu."))
                print(f"  virtual machine: processors {100 * (1 - (vm['vm.cpu.idle'] + vm['vm.cpu.iowait']) / all_):.0f}% busy, disk {100 * vm.get('vm.disk.busy', 0) / seconds:.0f}% busy")
            for source in ("containers", "mac"):
                grown, seconds = d.grown(source, start, end, lambda k: k.endswith(".cpu"))
                print(f"  processors in use, {source}: " + ", ".join(f"{k[:-4]} {v / seconds:.1f}" for k, v in sorted(grown.items(), key=lambda kv: -kv[1])[:8]))
            for server in ("chat-1", "chat-2", "chat-3"):
                print(f"  {server}: calls to Cassandra {most(server, 'chat_cassandra_calls'):.0f} of {most(server, 'chat_cassandra_calls_limit'):.0f}")
            return
    print(f"\n{l['round']} {l['load']['name']}: no goal was missed")


def faults(d):
    """Why a round does not count, by round. The second list has faults of Chat, which are bugs and not noise."""
    noise, bugs = collections.defaultdict(list), collections.defaultdict(list)
    for l in d.loads:
        name, changed = l["load"]["name"], lambda k: l["after"].get(k, 0) - (l.get("before") or {}).get(k, 0)
        if changed("offered") and changed("started_late") > .01 * changed("offered"):
            noise[l["round"]].append(f"{name}: {changed('started_late'):.0f} of {changed('offered'):.0f} messages started late")
        if any(v.get("on_battery") for v in d.window("mac", l["began"], l["ended"])[1]):
            noise[l["round"]].append(f"{name}: the Mac was on battery")
        for source in ("containers", "mac"):
            grown, seconds = d.grown(source, l["counted"], l["ended"], lambda k: k == "others.cpu")
            if seconds >= 20 and grown["others.cpu"] / seconds > 1.5:
                noise[l["round"]].append(f"{name}: others used {grown['others.cpu'] / seconds:.1f} processors ({source})")
        dropped = sum(v for (_, key), v in d.java(l, "dropped").items() if key == "Count")
        if dropped and not l["load"]["senders"] and name != "climb":
            noise[l["round"]].append(f"{name}: Cassandra dropped {dropped:.0f} messages")
        if name == "back after a restart":
            loaded = sum(v for server in ("chat-1", "chat-2", "chat-3") for k, v in d.grown(server, l["began"], l["ended"], lambda k: k.startswith(
                "dependency_duration_seconds_count") and any(f'operation="{o}"' in k for o in LOADING))[0].items())
            people = sum(kind == "sync" for _, kind, _, _, _ in d.events[l["round"], name])
            if loaded < people:
                noise[l["round"]].append(f"{name}: the {people} people were still in memory, so this says nothing about Cassandra")
        if left := l["after"].get("left.plain_tasks"):
            print(f"{l['round']}: {left:.0f} rows are left in plain_tasks after the stop")
        for k in ("twice", "out_of_order", "false_ticks", "failed", "refused"):
            if changed(k):
                bugs[l["round"]].append(f"{name}: {k} {changed(k):.0f}")
        if l["missing"]:
            bugs[l["round"]].append(f"{name}: missing {l['missing']}")
    return noise, bugs


COMPARED = ("conditional writes a message", "ordinary writes a message", "waits for the commit log, by statements a message", "reads a message",
            "rows put a message", "rows delete a message", "Cassandra processor ms a message", "saved a second", "single tick P50 ms", "single tick P95 ms",
            "single tick P99 ms", "second tick P50 ms", "second tick P95 ms", "second tick P99 ms", "arrives P95 ms", "blue tick P95 ms", "sync P95 ms")


KINDS = (("single tick", "single tick"), ("arrives", "arrival"), ("second tick", "double tick"))
ERRORS = (("missing", "missing"), ("twice", "twice"), ("out_of_order", "wrong order"), ("false_ticks", "false ticks"), ("refused", "refused"), ("failed", "failed"))


def summary(d, rows, noise, folder):
    """The table that people read: one line for each load and mode. Numbers are the mean of all rounds, errors their sum."""
    t = table(rows)
    rounds = collections.defaultdict(set)
    for r in rows:
        rounds[r[1], r[2]].add(r[0])
    columns = [("messages a second", "saved a second"), ("heavy writes a message", "conditional writes a message"), ("plain writes a message", "ordinary writes a message"),
               ("reads a message", "reads a message")]
    columns += [(f"{name} {p} ms", f"{kind} {p} ms") for kind, name in KINDS for p in ("P50", "P95", "P99")]
    columns += [("Cassandra processors", "Cassandra processors in use"), ("Cassandra processor ms a message", "Cassandra processor ms a message"),
                ("disk busy", "disk busy, share"), ("Cassandra wrote MB a second", "Cassandra wrote MB a second")]
    loads = [l for l in dict.fromkeys(l["load"]["name"] for l in d.loads) if l not in PHASES and not l.startswith("back after")]
    # Errors count wherever they come up: also while people warm up or come back.
    errors = lambda mode, load, metric: sum(sum(v) for (m, l, k), v in t.items() if m == mode and k == metric and (l == load or load == "whole round"))
    modes = [m for m in NAMES if any(k[0] == m for k in t)]
    unsure = lambda mode, load: any(why.startswith(load + ":") for r in rounds[mode, load] for why in noise.get(r, []))
    with open(folder / "summary.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["load", "mode", "name", "rounds", "counts", *(c for c, _ in columns), *(name for _, name in ERRORS)])
        for load in [*loads, "whole round"]:
            for m in modes:
                if rounds[m, load]:
                    w.writerow([load, m, NAMES[m], len(rounds[m, load]), "no" if unsure(m, load) else "yes",
                                *(f"{mean(t[m, load, k]):.4g}" if (m, load, k) in t else "" for _, k in columns), *(f"{errors(m, load, k):.0f}" for k, _ in ERRORS)])

    out = ["# Results", "", "Means of all rounds. Times in ms as P50 / P95 / P99, from the moment when a message was due. Heavy: a conditional write. "
           "Plain: any other write. Reads do not contain the look at all hints once a minute. Processors and MB: all nodes of Cassandra together. "
           "Disk busy: the whole virtual machine. A star: a round of it does not count, see the end.", ""]
    cell = lambda v, digits=1: "-" if v is None else f"{v:.{digits}f}"
    for load in loads:
        out += [f"## {load}", "", "| Mode | Rounds | Messages/s | Heavy | Plain | Reads | Single tick | Arrival | Double tick | Processors | ms a message | Disk busy | MB/s written | "
                + " | ".join(name.capitalize() for _, name in ERRORS) + " |", "|---|" + "---:|" * (12 + len(ERRORS))]
        for m in modes:
            if not rounds[m, load]:
                continue
            get = lambda k: mean(t[m, load, k]) if (m, load, k) in t else None
            busy = get("disk busy, share")
            out.append(f"| {m} {NAMES[m]}{'*' if unsure(m, load) else ''} | {len(rounds[m, load])} | " + " | ".join([
                cell(get("saved a second")), *(cell(get(k + " a message"), 2) for k in ("conditional writes", "ordinary writes", "reads")),
                *(" / ".join(cell(get(f"{kind} {p} ms"), 0) for p in ("P50", "P95", "P99")) for kind, _ in KINDS),
                cell(get("Cassandra processors in use")), cell(get("Cassandra processor ms a message")), cell(busy and busy * 100, 0) + ("%" if busy is not None else ""),
                cell(get("Cassandra wrote MB a second")), *(f"{errors(m, load, k):.0f}" for k, _ in ERRORS)]) + " |")
        out.append("")
    out += ["## Whole round", "", "From the first message to the stop of all servers, counted by Cassandra itself: also what is saved late, and the first messages of each chat. "
            "A plain write here is also one to the list of open work. Errors of all loads together. `plain_tasks`: rows that were left there after the stop.", "",
            "| Mode | Rounds | Heavy | Plain | " + " | ".join(name.capitalize() for _, name in ERRORS) + " | Left in plain_tasks |", "|---|" + "---:|" * (4 + len(ERRORS))]
    for m in modes:
        get = lambda k: mean(t[m, "whole round", k]) if (m, "whole round", k) in t else None
        out.append(f"| {m} {NAMES[m]} | {len(rounds[m, 'whole round'])} | {cell(get('conditional writes a message'), 2)} | {cell(get('ordinary writes a message'), 2)} | "
                   + " | ".join(f"{errors(m, 'whole round', k):.0f}" for k, _ in ERRORS) + f" | {cell(get('rows left in plain_tasks'), 0)} |")
    bad = [f"- Round {r}: {w}" for r, why in noise.items() for w in why]
    out += ["", "## What does not count", "", *(bad or ["Every round counts."]), ""]
    (folder / "summary.md").write_text("\n".join(out))
    print("table", folder / "summary.md")


def waits_of_people(t, folder):
    """P50, P95 and P99 of the three times that people see: one row for each kind, one column for each load."""
    loads = [l for l in dict.fromkeys(k[1] for k in t) if any((m, l, "single tick P95 ms") in t for m in NAMES) and l not in PHASES]
    if not loads:
        return print("no numbers for the times")
    shades = (("P99", "#84b9f3"), ("P95", "#338ced"), ("P50", "#0f4a96"))  # an order, so steps of one color; the shortest one is in front
    fig, axes = plt.subplots(len(KINDS), len(loads), figsize=(max(4.5, 3.1 * len(loads)), .75 + 2.2 * len(KINDS)), squeeze=False)
    for row, (kind, name) in zip(axes, KINDS):
        for ax, load in zip(row, loads):
            shown = [m for m in NAMES if (m, load, f"{kind} P95 ms") in t]
            for x, m in enumerate(shown):
                for p, color in shades:
                    ax.bar(x, mean(t[m, load, f"{kind} {p} ms"]), .5, color=color, edgecolor="white", linewidth=1)
                ax.annotate(f"{mean(t[m, load, f'{kind} P99 ms']):.0f}", (x, mean(t[m, load, f"{kind} P99 ms"])), (0, 2), textcoords="offset points", ha="center", fontsize=7.5)
            ax.set_xticks(range(len(shown)), shown)
            ax.set_xlim(-.6, max(3, len(shown)) - .4)
            ax.set_title(f"{name.capitalize()}, {load}", fontsize=9)
            ax.margins(y=.16)
        row[0].set_ylabel("ms")
    head(fig, "What people wait for (" + ", ".join(f"{m} {NAMES[m]}" for m in NAMES if any(k[0] == m for k in t)) + ")",
         [plt.Rectangle((0, 0), 1, 1, color=c) for _, c in reversed(shades)], [p for p, _ in reversed(shades)])
    save(fig, folder, "times")


def comparison(rows, out):
    """Each mode against the original in the same pass: the first round of a mode with the first one of A, and so on.
    It is a difference only if all passes agree, and if it is larger than the one between the rounds of A."""
    passes, value = collections.defaultdict(list), {}
    for round_, mode, load, metric, v in rows:
        if round_ not in passes[mode]:
            passes[mode].append(round_)
        if v == v:
            value[round_, load, metric] = v
    w = csv.writer(out)
    w.writerow(["load", "metric", "mode", "original, middle", "this mode, middle", "ratio, middle", "ratios", "largest ratio between rounds of the original", "verdict"])
    middle = lambda v: sorted(v)[len(v) // 2] if len(v) % 2 else sum(sorted(v)[len(v) // 2 - 1:len(v) // 2 + 1]) / 2
    for load in dict.fromkeys(r[2] for r in rows):
        for metric in COMPARED:
            own = [value[r, load, metric] for r in passes["A"] if (r, load, metric) in value]
            noise = max(own) / min(own) if own and min(own) > 0 else math.nan
            for mode in (m for m in NAMES if m != "A" and m in passes):
                both = [(value[a, load, metric], value[b, load, metric]) for a, b in zip(passes["A"], passes[mode])
                        if (a, load, metric) in value and (b, load, metric) in value]
                ratios = [b / a for a, b in both if a > 0]
                if not both or not ratios:
                    continue
                verdict = "no difference"
                if len(ratios) < 2:
                    verdict = "only one pass"
                elif min(ratios) > 1 and middle(ratios) > noise:
                    verdict = "more"
                elif max(ratios) < 1 and middle(ratios) < 1 / noise:
                    verdict = "less"
                w.writerow([load, metric, mode, f"{middle([a for a, _ in both]):.4g}", f"{middle([b for _, b in both]):.4g}", f"{middle(ratios):.3f}",
                            " ".join(f"{r:.3f}" for r in ratios), f"{noise:.3f}", verdict])


def main():
    folder = pathlib.Path(sys.argv[1])
    if (folder / "loads.jsonl").exists():
        d = Data(folder)
        rows = results(d)
        with open(folder / "results.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["round", "mode", "load", "metric", "value"])
            w.writerows((*r[:4], "" if r[4] != r[4] else f"{r[4]:.6g}") for r in rows)
        print(len(rows), "numbers in", folder / "results.csv")
        noise, bugs = faults(d)
        for what, by in (("does not count", noise), ("has found a bug", bugs)):
            for round_, why in by.items():
                print(f"round {round_} {what}: " + "; ".join(why))
        if not {r[1] for r in rows} - set(NAMES):
            summary(d, rows, noise, folder)
        for round_ in dict.fromkeys(l["round"] for l in d.loads):
            timeline(d, folder / "charts", round_)
        for l in d.loads:
            if l["load"]["name"] in ("mix 40", "mix 100", "climb", "soak"):
                first_miss(d, l)
    else:  # only the numbers, for example from an older run
        rows = [(r["round"], r["mode"], r["load"], r["metric"], float(r["value"] or "nan")) for r in csv.DictReader(open(folder / "results.csv"))]
    if unknown := {r[1] for r in rows} - set(NAMES):
        sys.exit(f"put a name and a color for {', '.join(sorted(unknown))} at the top of this program")
    with open(folder / "comparison.csv", "w", newline="") as f:
        comparison(rows, f)
    t = table(rows)
    writes(t, folder / "charts")
    waits_of_people(t, folder / "charts")
    speed(t, folder / "charts")
    speed(t, folder / "charts", "second tick")


if __name__ == "__main__":
    main()
