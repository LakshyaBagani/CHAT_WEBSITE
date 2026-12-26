#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib>=3.10,<4"]
# ///
"""Draws the charts of a load test: charts.py <run folder> [<monitor folder>]

The run folder has manifest.json, the monitor folder monitor.jsonl. Each chart
becomes a PNG and an SVG in <run folder>/charts. A chart without any numbers is
left out, and the program says so.
"""

import collections
import datetime
import json
import math
import pathlib
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, NullFormatter

# Colors of series always mean the same thing in all charts.
BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"
INK, QUIET, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"
GOOD, WARNING, CRITICAL = "#0aac23", "#fbb315", "#dc3c3d"
# Percentiles have an order, so they are steps of one color.
P50, P95, P99 = "#84b9f3", "#338ced", "#0f4a96"
HEAT = LinearSegmentedColormap.from_list("blue", ["#f1f7fe", "#cce3fd", "#84b9f3", "#338ced", "#1757ac", "#0e3d7e"])

plt.rcParams.update({
    "font.family": ["Helvetica Neue", "Arial", "DejaVu Sans"], "font.size": 10, "text.color": INK,
    "axes.edgecolor": GRID, "axes.labelcolor": QUIET, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.grid": True, "axes.axisbelow": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
    "xtick.color": QUIET, "ytick.color": QUIET, "xtick.major.size": 0, "ytick.major.size": 0,
    "xtick.minor.size": 0, "ytick.minor.size": 0,
    "lines.linewidth": 2, "lines.solid_capstyle": "round", "lines.solid_joinstyle": "round",
    "legend.frameon": False, "legend.fontsize": 9, "figure.facecolor": SURFACE, "axes.facecolor": SURFACE,
    "svg.fonttype": "none",
})

WIDTH = 10  # seconds of a window
CALLS = {
    "direct_audio": "Direct, voice", "direct_video": "Direct, video", "turn_audio": "Over TURN, voice",
    "turn_video": "Over TURN, video", "group_audio": "Group, voice", "group_video": "Group, video",
    "pair_audio": "The first two, voice", "pair_video": "The first two, video",
}


# --- Reading ---------------------------------------------------------------


def lines(path):
    """All lines up to the first broken one, which is there after a crash."""
    found = []
    if not path.exists():
        return found
    with path.open() as f:
        for line in f:
            try:
                found.append(json.loads(line))
            except json.JSONDecodeError:
                print(f"{path}: the end is broken", file=sys.stderr)
                break
    return found


def seconds(text):
    """The time of a Go program in seconds. Python knows only microseconds."""
    return datetime.datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", text)).timestamp()


def highest(slot):
    """The highest value of a step of the histogram, like upper() in stats."""
    if slot < 32:
        return slot
    exp = (slot >> 5) - 1
    return (((slot & 31) + 32 + 1) << exp) - 1


def quantile(windows, name, q):
    """A quantile over several windows, in the unit of the histogram."""
    counts, most = collections.Counter(), 0
    for w in windows:
        if d := w.get("t", {}).get(name):
            counts.update({int(k): n for k, n in d["c"].items()})
            most = max(most, d["m"])
    total = sum(counts.values())
    if total == 0:
        return math.nan
    rank, seen = max(math.ceil(q * total), 1), 0
    for slot in sorted(counts):
        seen += counts[slot]
        if seen >= rank:
            return min(highest(slot), most)
    return most


def total(windows, name):
    return sum(w.get("n", {}).get(name, 0) for w in windows)


class Run:
    """All that is known about a run. Times are seconds since its start."""

    def __init__(self, folder, watched):
        self.folder = folder
        self.manifest = json.loads((folder / "manifest.json").read_text())
        ending = folder / "result.json"
        self.result = json.loads(ending.read_text()) if ending.exists() else {}
        self.start = seconds(self.manifest["start"])
        self.lines = [x for x in lines(folder / "run.jsonl") if x["elapsed_s"] > 0]
        self.windows = lines(folder / "windows.jsonl")
        self.stages = self.result.get("stages") or []
        end = max((s["to_s"] for s in self.stages), default=0) or math.inf
        if len(self.windows) and self.result.get("verdict") in (None, "INVALID"):  # it can have ended early
            end = min(end, (self.windows[-1]["i"] + 1) * WIDTH)
        if not math.isfinite(end):
            end = max((x["elapsed_s"] for x in self.lines), default=0)
        self.lines = [x for x in self.lines if x["elapsed_s"] <= end + WIDTH / 2]
        self.end = end
        self.planned = {round(x["elapsed_s"] / WIDTH) - 1: x["planned_rps"] for x in self.lines}
        # Nobody has judged the stages of a run that lost its controller.
        self.judged = any(s["verdict"] in ("met", "missed") for s in self.stages)
        self.readings = []
        for r in lines(watched / "monitor.jsonl") if watched else []:
            if 0 <= (t := seconds(r["t"]) - self.start) <= end + 300:
                self.readings.append((t, r["values"]))
        self.incidents = []
        if watched and (watched / "monitor.json").exists():
            self.incidents = json.loads((watched / "monitor.json").read_text()).get("incidents") or []

    def of(self, name):
        return [math.nan if x[name] is None else x[name] for x in self.lines]

    @property
    def minutes(self):
        return [x["elapsed_s"] / 60 for x in self.lines]

    def within(self, stage):
        return [w for w in self.windows if w["i"] * WIDTH >= stage["from_s"] - WIDTH / 2 and (w["i"] + 1) * WIDTH <= stage["to_s"] + WIDTH / 2]

    def signal(self, name, *by):
        """The values of a signal: labels to a list of (minute, value)."""
        found = collections.defaultdict(list)
        for t, values in self.readings:
            for text, value in values.get(name, {}).items():
                labels = dict(re.findall(r'(\w+)="((?:[^"\\]|\\.)*)"', text))
                key = tuple(labels.get(k, "") for k in by) if by else ()
                found[key].append((t / 60, math.nan if value is None else value))
        return found


# --- Drawing ---------------------------------------------------------------


def short(value, _=None):
    if value == 0:
        return "0"
    for limit, unit in ((1e9, "G"), (1e6, "M"), (1e4, "K")):
        if abs(value) >= limit:
            size = 1e3 if unit == "K" else limit
            return f"{value / size:.3g}{unit}"
    return f"{value:,.0f}" if abs(value) >= 100 else f"{value:.3g}"


def tidy(ax, title, unit="", log=False):
    """Names the axis and leaves some room above the lines, for names of stages."""
    ax.set_title(f"{title} ({unit})" if unit else title, pad=8)
    top = ax.dataLim.y1
    if log:
        ax.set_yscale("log")
        ax.yaxis.set_minor_formatter(NullFormatter())
        if math.isfinite(top) and top > 0:
            ax.set_ylim(top=2 * top)
    else:
        ax.set_ylim(0, 1.15 * top if math.isfinite(top) and top > 0 else 1)
    ax.yaxis.set_major_formatter(FuncFormatter(short))
    ax.grid(axis="x", visible=False)


def goal(ax, value, name):
    """Draws the line of a goal, with room for it when all values are far below."""
    ax.set_ylim(top=max(ax.get_ylim()[1], 2 * value))
    ax.axhline(value, color=QUIET, linewidth=1.5, dashes=(6, 4), zorder=1.5)
    ax.annotate(name, (1, value), xycoords=("axes fraction", "data"), xytext=(0, 3), textcoords="offset points", ha="right", va="bottom", color=QUIET, fontsize=8.5)


def stages(ax, run, names=False):
    """Marks when each stage began. Names are only written where there is room."""
    first, last = ax.get_xlim()
    free = -math.inf
    for s in run.stages:
        x = s["from_s"] / 60
        if not first <= x <= last:
            continue
        ax.axvline(x, color=GRID, linewidth=0.8, zorder=0)
        name = s["name"].replace("_", " ")
        needs = (last - first) * (len(name) + 1) * 0.0075
        if names and x >= free and (s["to_s"] / 60 - x >= needs * 0.6):
            ax.annotate(name, (x, 1), xycoords=("data", "axes fraction"), xytext=(3, -3), textcoords="offset points", va="top", color=QUIET, fontsize=7.5)
            free = x + needs


def over_time(run, rows, height=2.4):
    fig, axes = plt.subplots(rows, 1, figsize=(12, height * rows + 1), sharex=True, squeeze=False)
    axes = [a for row in axes for a in row]
    axes[-1].set_xlabel("minutes since the start")
    for ax in axes:
        ax.set_xlim(0, max(run.end / 60, 0.1))
    return fig, axes


def legend(ax):
    """Above the plot, so that it never lies on a line."""
    ax.legend(loc="lower right", bbox_to_anchor=(1, 0.99), ncols=4, borderaxespad=0, columnspacing=1.6)


def headline(fig, text, below):
    inch = 1 / fig.get_figheight()
    fig.tight_layout(rect=(0, 0, 1, 1 - 0.65 * inch))
    fig.text(0.01, 1 - 0.12 * inch, text, ha="left", va="top", fontsize=15, fontweight="bold")
    fig.text(0.01, 1 - 0.42 * inch, below, ha="left", va="top", color=QUIET, fontsize=10)


def about(run):
    m = run.manifest
    return f"Run {m['run_id']}, profile {m['profile']}, {m['start'][:16].replace('T', ' ')}"


# --- The charts ------------------------------------------------------------


def load(run):
    fig, (users, writers, calls) = over_time(run, 3)
    x = run.minutes
    for ax, title, real, planned in ((users, "Users online", "users", "planned_users"), (writers, "Users who wrote in the last minute", "senders", "planned_senders")):
        ax.plot(x, run.of(planned), color=QUIET, linewidth=1.5, dashes=(6, 4), label="planned")
        ax.plot(x, run.of(real), color=BLUE, label="real")
        tidy(ax, title)
        legend(ax)
    calls.plot(x, run.of("planned_calls"), color=QUIET, linewidth=1.5, dashes=(6, 4), label="planned 1:1 calls")
    calls.plot(x, [a + v for a, v in zip(run.of("audio_calls"), run.of("video_calls"))], color=BLUE, label="1:1 calls")
    calls.plot(x, run.of("group_call_people"), color=ORANGE, label="people in group calls")
    tidy(calls, "Calls at the same time")
    legend(calls)
    for ax in (users, writers, calls):
        stages(ax, run, names=ax is users)
    headline(fig, "The load that was planned and the load that was there", about(run))
    return fig


def messages(run):
    fig, (sent, copies) = over_time(run, 2, 3)
    x = run.minutes
    sent.plot(x, run.of("planned_rps"), color=QUIET, linewidth=1.5, dashes=(6, 4), label="planned")
    sent.plot(x, run.of("send_rps"), color=BLUE, label="sent")
    sent.plot(x, run.of("ack_rps"), color=ORANGE, label="confirmed by the server")
    tidy(sent, "Messages that users write", "per second")
    legend(sent)
    copies.plot(x, run.of("copies_rps"), color=AQUA)
    tidy(copies, "Copies that reach the phones of the others", "per second")
    for ax in (sent, copies):
        stages(ax, run, names=ax is sent)
    headline(fig, "Messages per second", about(run))
    return fig


def steady(run, window, stage):
    """Whether the load of the stage was planned for the whole window, so it is no part of a ramp."""
    planned = run.planned.get(window["i"])
    return planned is not None and abs(planned - stage["level"]["sends_per_s"]) <= 0.02 * stage["level"]["sends_per_s"]


def waiting(run):
    """Latency by load. Holds with the same load are put together."""
    levels = collections.defaultdict(list)
    for s in run.stages:
        if (s["verdict"] in ("met", "missed") or not run.judged) and not s.get("wave") and not re.search("recover|burst|drain|down", s["name"]):
            levels[s["level"]["sends_per_s"]] += [w for w in run.within(s) if steady(run, w, s)]
    levels = {k: v for k, v in sorted(levels.items()) if k > 0 and v}
    if len(levels) < 2:
        return None
    limits = run.manifest["limits"]
    kinds = [("tick", "Single tick", limits["tick"]), ("direct", "Direct message", limits["direct"]), ("group", "Group message", limits["group"])]
    fig, axes = plt.subplots(1, 3, figsize=(13, 5), sharey=True)
    for ax, (key, title, limit) in zip(axes, kinds):
        for q, color, name in ((0.5, P50, "half of all (p50)"), (0.95, P95, "95 of 100 (p95)"), (0.99, P99, "99 of 100 (p99)")):
            ax.plot(list(levels), [quantile(w, key, q) / 1000 for w in levels.values()], color=color, marker="o", markersize=8, markeredgecolor=SURFACE, markeredgewidth=2, label=name)
        tidy(ax, title, log=True)
        ax.set_xscale("log")
        ax.set_xticks(list(levels), [short(v) for v in levels])
        ax.xaxis.set_minor_formatter(NullFormatter())
        ax.set_xlabel("messages per second")
        goal(ax, limit / 1e6, f"goal for p99: {limit / 1e6:.0f} ms")
    axes[0].set_ylabel("milliseconds")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper right", ncols=3, bbox_to_anchor=(0.99, 0.985))
    headline(fig, "How long users wait at each load", about(run) + ". Tick: until the sender sees the message as sent. The others: until it is shown.")
    return fig


def first_pair(run):
    fig, (ax,) = over_time(run, 1, 4.5)
    x = run.minutes
    ax.plot(x, run.of("direct_p99_ms"), color=BLUE, label="all users, p99")
    ax.plot(x, run.of("direct_p50_ms"), color=P50, label="all users, p50")
    ax.plot(x, run.of("pair_p99_ms"), color=ORANGE, label="the first two users, slowest of ten seconds")
    tidy(ax, "Time until a direct message is shown", "milliseconds", log=True)
    goal(ax, run.manifest["limits"]["direct"] / 1e6, "goal for p99")
    stages(ax, run, names=True)
    legend(ax)
    headline(fig, "Do two users notice when all the others come?", about(run))
    return fig


def calls(run):
    healthy = [w for s in run.stages if s["verdict"] in ("met", "missed", "watched") for w in run.within(s)]
    kinds = [k for k in CALLS if total(healthy, "call_ok_" + k) + total(healthy, "call_failed_" + k) > 0]
    if not kinds:
        return None
    limits = run.manifest["limits"]

    def failed(k):
        ok, bad = total(healthy, "call_ok_" + k), total(healthy, "call_failed_" + k)
        return 100 * bad / (ok + bad)

    parts = [
        ("Set-up, p95", "ms", lambda k: quantile(healthy, "call_setup_" + k, 0.95) / 1000, limits["call_setup"] / 1e6),
        ("Not set up in 5 s", "%", failed, 100 - 100 * limits["calls_ok"]),
        ("Lost connection", "%", lambda k: 100 * total(healthy, "call_dropped_" + k) / max(total(healthy, "call_ok_" + k), 1), 100 * limits["call_drops"]),
        ("Lost packets, p95", "%", lambda k: 100 * quantile(healthy, "loss_" + k, 0.95) / LOSS_UNIT, 100 * limits["loss"]),
        ("Jitter, p95", "ms", lambda k: quantile(healthy, "jitter_" + k, 0.95) / 1000, limits["jitter"] / 1e6),
    ]
    fig, axes = plt.subplots(1, len(parts), figsize=(14, 1.6 + 0.5 * len(kinds)), sharey=True)
    names = [CALLS[k] for k in kinds]
    for ax, (title, unit, value, limit) in zip(axes, parts):
        values = [value(k) for k in kinds]
        ax.barh(names, [0 if math.isnan(v) else v for v in values], height=0.5, color=BLUE)
        for y, v in enumerate(values):
            ax.annotate("no data" if math.isnan(v) else short(v), (0 if math.isnan(v) else v, y), xytext=(4, 0), textcoords="offset points", va="center", fontsize=9)
        ax.axvline(limit, color=QUIET, linewidth=1.5, dashes=(6, 4))
        ax.set_xlim(0, 1.25 * max([limit] + [v for v in values if not math.isnan(v)]))
        ax.set_title(f"{title} ({unit})", pad=18)
        ax.annotate(f"goal: {short(limit)}", (limit, 1), xycoords=("data", "axes fraction"), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", color=QUIET, fontsize=8.5)
        ax.xaxis.set_major_formatter(FuncFormatter(short))
        ax.grid(axis="y", visible=False)
    axes[0].invert_yaxis()
    axes[0].tick_params(axis="y", labelcolor=INK)
    counts = ", ".join(f"{total(healthy, 'call_ok_' + k) + total(healthy, 'call_failed_' + k)} {CALLS[k].lower()}" for k in kinds)
    headline(fig, "Quality of calls, for each way they can take", f"{about(run)}. Counted: {counts}.")
    return fig


LOSS_UNIT = 100_000  # calls.LossUnit


def services(run):
    def add(a, b):
        return a + b

    columns = [
        (("service_cpu",), "Processors in use", 1, "", max), (("service_memory",), "Memory", 1 / 2**20, "MB", max), (("service_goroutines",), "Goroutines", 1, "", max),
        (("service_gc",), "Time for cleaning memory", 100, "%", max), (("rpc_p99", "http_p99"), "Slowest requests, p99", 1000, "ms", max),
        (("rpc_failed", "http_failed"), "Failed requests", 1, "per second", add),
    ]
    data = [collections.defaultdict(dict) for _ in columns]
    for i, (signals, _, scale, _, both) in enumerate(columns):
        for name in signals:
            for (service,), points in run.signal(name, "service").items():
                for x, v in points:
                    if not math.isnan(v):
                        data[i][service][x] = both(data[i][service].get(x, 0), v * scale)
    names = sorted({s for d in data for s in d if s and s != "gateway"})
    if not names:
        return None
    fig, axes = plt.subplots(len(names), len(columns), figsize=(16, 1.25 * len(names) + 1.2), sharex=True, sharey="col", squeeze=False)
    for r, service in enumerate(names):
        for c, (_, title, _, unit, _) in enumerate(columns):
            ax = axes[r][c]
            points = sorted(data[c][service].items())
            ax.plot([x for x, _ in points], [v for _, v in points], color=BLUE, linewidth=1.5)
            ax.set_xlim(0, max(run.end / 60, 0.1))
            ax.grid(axis="x", visible=False)
            ax.yaxis.set_major_formatter(FuncFormatter(short))
            ax.locator_params(axis="y", nbins=3)
            ax.tick_params(labelsize=8)
            if points:
                x, v = max(points, key=lambda p: p[1])
                ax.annotate(f"max {short(v)}", (1, 1), xycoords="axes fraction", xytext=(-2, -1), textcoords="offset points", ha="right", va="top", fontsize=8)
            if r == 0:
                ax.set_title(title + (f" ({unit})" if unit else ""), fontsize=9.5)
            if c == 0:
                ax.set_ylabel(service, rotation=0, ha="right", va="center", color=INK, fontsize=10, labelpad=14)
            if r == len(names) - 1:
                ax.set_xlabel("minutes", fontsize=8)
    for c in range(len(columns)):
        most = max((v for d in data[c].values() for v in d.values()), default=0)
        axes[0][c].set_ylim(0, 1.35 * most or 1)  # with room for the text above the line
    headline(fig, "What each service needs", about(run) + ". A column has the same scale for all services.")
    return fig


def database(run):
    """How Cassandra behaves when more messages are written."""
    rate = {}
    for x in run.lines:
        rate[round(x["elapsed_s"] / WIDTH)] = x["send_rps"]

    def points(signal, by, want, scale):
        found = []
        for key, values in run.signal(signal, *by).items():
            if want(key):
                found += [(rate[round(m * 60 / WIDTH)], v * scale) for m, v in values if round(m * 60 / WIDTH) in rate and not math.isnan(v)]
        return found

    kinds = [
        ("Asked by Chat, p99", "ms", [(None, points("dependency_p99", ("service", "dependency"), lambda k: k == ("chat", "cassandra"), 1000))]),
        ("Inside Cassandra, p99", "ms", [(name, points("cassandra_p99", ("scope",), lambda k, s=scope: k == (s,), 1000)) for name, scope in (("conditional writes", "CASWrite"), ("writes", "Write"), ("reads", "Read"))]),
        ("Writers in each other's way, p99", "tries", [(None, points("cassandra_contention", ("scope",), lambda k: k == ("CASWrite",), 1))]),
        ("Wait for the disk, p99", "ms", [(None, points("cassandra_commit_wait_p99", (), lambda _: True, 1000))]),
    ]
    kinds = [k for k in kinds if any(p for _, p in k[2])]
    if not kinds:
        return None
    fig, axes = plt.subplots(1, len(kinds), figsize=(1.5 + 4.2 * len(kinds), 4.8), squeeze=False)
    for ax, (title, unit, series) in zip(axes[0], kinds):
        for (name, dots), color in zip(series, (BLUE, ORANGE, AQUA)):
            ax.scatter([x for x, _ in dots], [y for _, y in dots], s=40, color=color, edgecolors=SURFACE, linewidths=1, label=name)
        tidy(ax, title, unit)
        ax.set_xlim(left=0)
        ax.xaxis.set_major_formatter(FuncFormatter(short))
        ax.set_xlabel("messages per second")
        if series[0][0]:
            ax.legend(loc="upper left", bbox_to_anchor=(0, 0.99), handletextpad=0.2)
    headline(fig, "Cassandra when more is written", about(run) + ". Each dot is ten seconds.")
    return fig


def zoom(run):
    """The bursts and how fast everything is normal again."""
    bursts = [i for i, s in enumerate(run.stages) if "burst" in s["name"]]
    if not bursts:
        return None
    fig, axes = plt.subplots(3, len(bursts), figsize=(4 + 4.5 * len(bursts), 8), sharex="col", sharey="row", squeeze=False)
    backlog = {}
    for name in ("chat_oldest_task", "kafka_oldest", "outbox_oldest"):
        for points in run.signal(name).values():
            for x, v in points:
                if not math.isnan(v):
                    backlog[x] = max(backlog.get(x, 0), v)
    for c, i in enumerate(bursts):
        burst = run.stages[i]
        after = run.stages[i + 1] if i + 1 < len(run.stages) else burst
        first, last = max(burst["from_s"] / 60 - 1, 0), after["to_s"] / 60
        keep = [k for k, x in enumerate(run.minutes) if first <= x <= last]
        x = [run.minutes[k] for k in keep]
        for name, color, text in (("send_rps", BLUE, "sent"), ("ack_rps", ORANGE, "confirmed")):
            axes[0][c].plot(x, [run.of(name)[k] for k in keep], color=color, label=text)
        for name, color, text in (("ack_p50_ms", P50, "p50"), ("ack_p99_ms", P99, "p99")):
            axes[1][c].plot(x, [run.of(name)[k] for k in keep], color=color, label=text)
        waits = sorted((m, v) for m, v in backlog.items() if first <= m <= last)
        axes[2][c].plot([m for m, _ in waits], [v for _, v in waits], color=BLUE)
        tidy(axes[0][c], f"{burst['name'].replace('_', ' ')}: messages", "per second")
        tidy(axes[1][c], "Single tick", "milliseconds", log=True)
        tidy(axes[2][c], "Oldest work that waits", "seconds")
        axes[2][c].set_xlabel("minutes since the start")
        for ax in axes[:, c]:
            ax.set_xlim(first, last)
            ax.axvspan(burst["from_s"] / 60, burst["to_s"] / 60, color=ORANGE, alpha=0.10, linewidth=0)
        for ax in axes[:2, c]:
            legend(ax)
    headline(fig, "Sudden load, and how fast it is over", about(run) + ". The burst is the colored part.")
    return fig


def waves(run):
    """The random waves that grow until something fails."""
    mine = [s for s in run.stages if s.get("wave")]
    if not mine:
        return None
    looks = {"fine": (GOOD, "✓ fine"), "slowed": (WARNING, "! slowed"), "broken": (CRITICAL, "✕ broken")}
    first, last = mine[0]["from_s"] / 60 - 0.5, mine[-1]["to_s"] / 60 + 0.2
    keep = [k for k, x in enumerate(run.minutes) if first <= x <= last]
    x = [run.minutes[k] for k in keep]
    fig, axes = plt.subplots(3, 1, figsize=(13, 9), sharex=True)
    rows = [
        ("Users online", "", [("planned_users", None, "planned"), ("users", BLUE, "real")], False),
        ("Messages", "per second", [("planned_rps", None, "planned"), ("send_rps", BLUE, "sent"), ("ack_rps", ORANGE, "confirmed")], False),
        ("Single tick", "milliseconds", [("ack_p50_ms", P50, "p50"), ("ack_p99_ms", P99, "p99")], True),
    ]
    for ax, (title, unit, series, log) in zip(axes, rows):
        for name, color, text in series:
            style = {"color": color} if color else {"color": QUIET, "linewidth": 1.5, "dashes": (6, 4)}
            ax.plot(x, [run.of(name)[k] for k in keep], label=text, **style)
        tidy(ax, title, unit, log=log)
        ax.set_xlim(first, last)
        for s in mine:
            if s["verdict"] in looks:
                ax.axvspan(s["from_s"] / 60, s["to_s"] / 60, color=looks[s["verdict"]][0], alpha=0.12, linewidth=0)
        legend(ax)
    seen = [v for v in looks if any(s["verdict"] == v for s in mine)]
    marks = [Line2D([], [], color=looks[v][0], alpha=0.4, linewidth=8, label=looks[v][1]) for v in seen]
    fig.legend(handles=marks, loc="upper right", ncols=3, bbox_to_anchor=(0.99, 0.985))
    axes[-1].set_xlabel("minutes since the start")
    broke, stopped = run.result.get("broke"), run.result.get("stopped")
    end = f"Nothing broke until the run ended early: {stopped}." if stopped else "Nothing broke."
    if broke:
        end = f"It broke at {broke['level']['users']:,} users and {broke['level']['sends_per_s']:,.0f} messages per second."
    headline(fig, "Random waves that grow until something fails", f"{about(run)}. {end}")
    return fig


def machines(run):
    parts = [("host_cpu", "Processors in use", ("cluster", "host")), ("host_memory", "Memory in use", ("cluster", "host")), ("host_disk_busy", "Disk busy", ("cluster", "host"))]
    parts = [(title, run.signal(name, *by)) for name, title, by in parts]
    parts = [(t, d) for t, d in parts if d]
    if not parts:
        return None
    hosts = sorted({k for _, d in parts for k in d})
    fig, axes = plt.subplots(len(parts), 1, figsize=(13, (0.32 * len(hosts) + 0.9) * len(parts) + 1), sharex=True, squeeze=False)
    times = [t / 60 for t, _ in run.readings]
    # Each cell goes to the next reading. With "nearest" a single machine would get a row without height.
    edges = times + [times[-1] + (times[-1] - times[0]) / max(len(times) - 1, 1)]
    picture = None
    for ax, (title, data) in zip(axes[:, 0], parts):
        grid = []
        for h in hosts:
            row = collections.defaultdict(float)
            for x, v in data.get(h, []):
                row[x] = max(row[x], 0 if math.isnan(v) else v)
            grid.append([min(row.get(x, math.nan), 1) for x in times])
        picture = ax.pcolormesh(edges, [y - 0.5 for y in range(len(hosts) + 1)], grid, cmap=HEAT, vmin=0, vmax=1, rasterized=True)
        ax.set_yticks(range(len(hosts)), [f"{c} / {h}" if c != h else h for c, h in hosts], color=INK, fontsize=9)
        ax.invert_yaxis()
        ax.set_title(title)
        ax.grid(visible=False)
        ax.set_xlim(0, max(run.end / 60, 0.1))
        stages(ax, run)
    axes[-1][0].set_xlabel("minutes since the start")
    headline(fig, "How busy each machine is", about(run))
    bar = fig.colorbar(picture, ax=axes[:, 0], shrink=0.6, pad=0.01, format=FuncFormatter(lambda v, _: f"{100 * v:.0f}%"))
    bar.outline.set_visible(False)
    return fig


def problems(run):
    """What was bad, and when: the first one is the best hint."""
    rows = collections.OrderedDict()
    for i in run.incidents:
        first = seconds(i["from"]) - run.start
        last = seconds(i["to"]) - run.start if i.get("to") else run.end
        if last < 0 or first > run.end + 60:
            continue
        labels = ", ".join(v for v in (i.get("labels") or {}).values())
        rows.setdefault((i["text"] + (f" ({labels})" if labels else ""), bool(i.get("stop"))), []).append((max(first, 0) / 60, max(last, 0) / 60))
    if not rows:
        return None
    most = 30
    shown = list(rows.items())[:most]
    fig, ax = plt.subplots(figsize=(13, 0.34 * len(shown) + 1.8))
    for y, ((_, stop), spans) in enumerate(shown):
        for a, b in spans:
            ax.barh(y, max(b - a, run.end / 60 / 300), left=a, height=0.5, color=CRITICAL if stop else BLUE)
    ax.set_yticks(range(len(shown)), [("✕ " if stop else "") + text for (text, stop), _ in shown], color=INK, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlim(0, max(run.end / 60, 0.1))
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("minutes since the start")
    stages(ax, run)
    more = f" The first {most} of {len(rows)}." if len(rows) > most else ""
    headline(fig, "What became slow or full, in order", f"{about(run)}. ✕ ends the run.{more}")
    return fig


CHARTS = [load, messages, waiting, first_pair, calls, services, database, zoom, waves, machines, problems]


def main():
    if not 2 <= len(sys.argv) <= 3:
        sys.exit(__doc__)
    run = Run(pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]) if len(sys.argv) == 3 else None)
    if not run.lines:
        sys.exit("the run has no numbers")
    out = run.folder / "charts"
    out.mkdir(exist_ok=True)
    for n, chart in enumerate(CHARTS, 1):
        name = f"{n:02}-{chart.__name__.replace('_', '-')}"
        fig = chart(run)
        if fig is None:
            print(f"{name}: there are no numbers for it")
            continue
        for kind in ("png", "svg"):
            fig.savefig(out / f"{name}.{kind}", dpi=160)
        plt.close(fig)
        print(out / f"{name}.png")


if __name__ == "__main__":
    main()
