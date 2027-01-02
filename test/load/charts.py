#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib>=3.10,<4"]
# ///
"""Draws the charts of a load test: charts.py <run folder> [<monitor folder>]
or of a plan: charts.py plan <file of "load dry-run -json"> <picture.png>

The run folder has manifest.json, the monitor folder monitor.jsonl. The charts of the
way to each limit also need stages.json, which "load report" writes. Each chart
becomes a PNG and an SVG in <run folder>/charts. A chart without any numbers is
left out, and the program says so. The picture of a plan says that it is one.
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
        steps = folder / "stages.json"  # from "load report"; what each stage was for
        self.steps = {x["index"]: x.get("step") for x in json.loads(steps.read_text())} if steps.exists() else {}
        workload = folder / "workload.json"
        self.workload = json.loads(workload.read_text()) if workload.exists() else {}
        self.repairs = lines(folder / "repairs.jsonl")
        self.planned = {round(x["elapsed_s"] / WIDTH) - 1: x["planned_rps"] for x in self.lines}
        # How long each stage grew before it was held.
        placed = lines(folder / "stages.jsonl")
        self.ramps = {x["index"]: x["stage"]["ramp"] / 1e9 for x in placed}
        self.holds = {x["index"]: x["stage"]["hold"] / 1e9 for x in placed}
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
    groups = [("", BLUE, healthy)]
    if any(s.get("phase") for s in run.stages):  # it goes beyond the limit again and again, so good and bad are apart
        groups = [(text, color, [w for s in run.stages if s["verdict"] == v for w in run.within(s)]) for text, color, v in (("in healthy stages", BLUE, "met"), ("in failed stages", CRITICAL, "missed"))]
        groups = [g for g in groups if g[2]]
    kinds = [k for k in CALLS if total(healthy, "call_ok_" + k) + total(healthy, "call_failed_" + k) > 0]
    if not kinds:
        return None
    limits = run.manifest["limits"]

    def failed(w, k):
        ok, bad = total(w, "call_ok_" + k), total(w, "call_failed_" + k)
        return 100 * bad / (ok + bad) if ok + bad else math.nan

    parts = [
        ("Set-up, p95", "ms", lambda w, k: quantile(w, "call_setup_" + k, 0.95) / 1000, limits["call_setup"] / 1e6),
        ("Not set up in 5 s", "%", failed, 100 - 100 * limits["calls_ok"]),
        ("Lost connection", "%", lambda w, k: 100 * total(w, "call_dropped_" + k) / max(total(w, "call_ok_" + k), 1), 100 * limits["call_drops"]),
        ("Lost packets, p95", "%", lambda w, k: 100 * quantile(w, "loss_" + k, 0.95) / LOSS_UNIT, 100 * limits["loss"]),
        ("Jitter, p95", "ms", lambda w, k: quantile(w, "jitter_" + k, 0.95) / 1000, limits["jitter"] / 1e6),
    ]
    fig, axes = plt.subplots(1, len(parts), figsize=(14, 1.6 + (0.5 + 0.2 * (len(groups) - 1)) * len(kinds)), sharey=True)
    names = [CALLS[k] for k in kinds]
    behind = {"facecolor": SURFACE, "pad": 0.5, "linewidth": 0} if len(groups) > 1 else None  # with two bars, a number often lies on the goal
    for ax, (title, unit, value, limit) in zip(axes, parts):
        values = []
        thick = 0.5 if len(groups) == 1 else 0.36
        for g, (_, color, w) in enumerate(groups):
            mine, places = [value(w, k) for k in kinds], [y + (g - (len(groups) - 1) / 2) * thick for y in range(len(kinds))]
            ax.barh(places, [0 if math.isnan(v) else v for v in mine], height=thick, color=color)
            values += zip(places, mine)
        ax.set_yticks(range(len(kinds)), names)
        for y, v in values:
            ax.annotate("no data" if math.isnan(v) else short(v), (0 if math.isnan(v) else v, y), xytext=(4, 0), textcoords="offset points", va="center", fontsize=9, bbox=behind)
        ax.axvline(limit, color=QUIET, linewidth=1.5, dashes=(6, 4))
        ax.set_xlim(0, 1.25 * max([limit] + [v for _, v in values if not math.isnan(v)]))
        ax.set_title(f"{title} ({unit})", pad=18)
        ax.annotate(f"goal: {short(limit)}", (limit, 1), xycoords=("data", "axes fraction"), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", color=QUIET, fontsize=8.5)
        ax.xaxis.set_major_formatter(FuncFormatter(short))
        ax.grid(axis="y", visible=False)
    axes[0].invert_yaxis()
    axes[0].tick_params(axis="y", labelcolor=INK)
    if groups[0][0]:
        fig.legend(handles=[Line2D([], [], color=c, linewidth=8, label=text) for text, c, _ in groups], loc="upper right", ncols=2, bbox_to_anchor=(0.99, 0.985))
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
    """How BookKeeper behaves when more messages are written."""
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
        ("On the disks of a quorum", "ms", [("half of the entries", points("store_append_p50", (), lambda _: True, 1000)), ("p99", points("store_append_p99", (), lambda _: True, 1000)), ("p99 of the slowest shard", points("store_append_p99_worst", (), lambda _: True, 1000))]),
        ("Asked of a bookie, p99", "ms", [(None, points("bookie_add_p99", ("host",), lambda _: True, 1000))]),
        ("Wait for the disk of the journal, p99", "ms", [(None, points("bookie_sync_p99", ("host",), lambda _: True, 1000))]),
        ("Changes that wait in Chat", "changes", [(None, points("store_waiting", (), lambda _: True, 1))]),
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
    headline(fig, "BookKeeper when more is written", about(run) + ". Each dot is ten seconds.")
    return fig


def zoom(run):
    """The bursts and how fast everything is normal again."""
    bursts = [i for i, s in enumerate(run.stages) if "burst" in s["name"] and "recover" not in s["name"]]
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
        name = burst["name"].replace("_", " ")
        if len(bursts) <= 3:
            tidy(axes[0][c], f"{name}: messages", "per second")
        else:  # there is no room for more
            tidy(axes[0][c], name)
            axes[0][0].set_ylabel("messages per second")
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


# --- A run that looks for more than one limit -------------------------------

PHASES = {
    "waves": "Waves", "reference": "Reference", "throughput": "Messages alone", "connections": "Connections alone",
    "combined": "Together", "confirm": "Long hold", "bursts": "Bursts", "faults": "Faults", "recovery": "Recovery",
}
LOOKS = {  # verdict of a stage: color, marker, name
    "met": (GOOD, "o", "healthy"), "missed": (CRITICAL, "X", "failed"), "invalid": (WARNING, "s", "invalid: the load tool"),
    "watched": (ORANGE, "D", "burst, only watched"),
}


def bands(axes, spans, names_on):
    """Shows the phases as stripes: (name, first minute, last minute)."""
    together = []
    for name, a, b in spans:
        if together and together[-1][0] == name and a - together[-1][2] < 0.01:
            together[-1][2] = b
        else:
            together.append([name, a, b])
    for i, (name, a, b) in enumerate(together):
        for ax in axes:
            if i % 2:
                ax.axvspan(a, b, color="#f4f4f4", linewidth=0, zorder=-1)
            ax.axvline(a, color=GRID, linewidth=0.8, zorder=0)
        first, last = names_on.get_xlim()
        text = PHASES.get(name, name)
        if len(text) * 0.0085 > (b - a) / (last - first):
            text = text.replace(" ", "\n")
        narrow = max(len(x) for x in text.split("\n")) * 0.0085 > (b - a) / (last - first)
        names_on.annotate(text, ((a + b) / 2, 1), xycoords=("data", "axes fraction"), xytext=(0, -4), textcoords="offset points", ha="center", va="top", fontsize=8.5, color=INK, rotation=90 if narrow else 0, bbox={"facecolor": SURFACE, "alpha": 0.7, "pad": 1, "linewidth": 0})


def phases(run, axes, names_on):
    bands(axes, [(s["phase"], s["from_s"] / 60, s["to_s"] / 60) for s in run.stages if s.get("phase")], names_on)


def axis_of(run, phase):
    return next((a for a in run.result.get("axes") or [] if a["phase"] == phase), {})


def held(run, stage):
    """The windows of a stage without its ramp. After more load, only the second half counts."""
    found = run.within(stage)
    hold = run.ramps.get(stage["index"], 0) + stage["from_s"]
    before = [s for s in run.stages if s["index"] < stage["index"]]
    if before and stage["verdict"] == "met" and before[-1]["level"]["sends_per_s"] > stage["level"]["sends_per_s"]:
        hold = max(hold, (stage["from_s"] + stage["to_s"]) / 2)
    return [w for w in found if w["i"] * WIDTH >= hold - WIDTH / 2]


def agreed(run):
    """The plan that everybody agreed on, for the time when everything is healthy."""
    at, points = 0, []
    for s in run.manifest.get("timeline") or []:
        users = s["level"]["users"]
        if not points:
            points.append((0, users))
        elif s["ramp"] == 0:
            points.append((at / 60, users))
        points.append(((at + s["ramp"] / 1e9) / 60, users))
        at += (s["ramp"] + s["hold"]) / 1e9
        points.append((at / 60, users))
    return points


def whole_run(run):
    fig, (users, sent, all_planned) = over_time(run, 3, 3)
    x = run.minutes
    for ax, title, unit, planned, series in (
        (users, "Users online", "", "planned_users", (("users", BLUE, "measured"),)),
        (sent, "Messages", "per second", "planned_rps", (("send_rps", BLUE, "sent"), ("ack_rps", ORANGE, "confirmed"))),
    ):
        for name, color, text in series:
            ax.plot(x, run.of(name), color=color, label=text)
        ax.plot(x, run.of(planned), color=INK, linewidth=1.2, dashes=(5, 3), label="planned by the search")
        tidy(ax, title, unit)
        ax.set_ylim(top=1.12 * ax.get_ylim()[1])
        legend(ax)
    points = agreed(run)
    all_planned.plot(x, run.of("users"), color=BLUE, label="measured")
    all_planned.plot([a for a, _ in points], [b for _, b in points], color=QUIET, linewidth=1.5, dashes=(6, 4), label="agreed plan, if everything is healthy (not measured)")
    tidy(all_planned, "Users online, and the agreed plan at the same minute")
    legend(all_planned)
    for s in run.stages:
        if s["verdict"] == "missed":
            for ax in (users, sent):
                ax.axvspan(s["from_s"] / 60, s["to_s"] / 60, color=CRITICAL, alpha=0.12, linewidth=0)
    phases(run, (users, sent, all_planned), users)
    longer = f" The agreed plan would go on until minute {points[-1][0]:.0f}." if points and points[-1][0] > run.end / 60 + 1 else ""
    headline(fig, "The whole run", about(run) + "." + (" Red: a load that failed." if any(s["verdict"] == "missed" for s in run.stages) else "") + longer)
    return fig


# Old work still waits in these steps, so the times are not those of their load.
DRAINING = ("back to a healthy load", "after a burst", "kept low for a repair")


def points_of(run, phase):
    """Loads that were held, with their windows: (messages/s, verdict) to a list."""
    found = collections.defaultdict(list)
    base = next((s["level"]["users"] for s in run.stages if s.get("phase") == phase), None)
    for s in run.stages:
        mine = s.get("phase") == phase or phase == "throughput" and s.get("phase") == "confirm" or s.get("phase") == "reference" and s["level"]["users"] == base
        if mine and run.steps.get(s["index"]) not in DRAINING and s["verdict"] in LOOKS and (w := held(run, s)):
            found[s["level"]["sends_per_s"], s["verdict"]] += w
    return found


def verdicts(fig, seen, extra=()):
    marks = [Line2D([], [], color=LOOKS[v][0], marker=LOOKS[v][1], linestyle="", markersize=9, label=LOOKS[v][2]) for v in LOOKS if v in seen]
    fig.legend(handles=[*marks, *extra], loc="upper right", ncols=len(marks) + len(extra), bbox_to_anchor=(0.99, 0.985))


def messages_alone(run):
    found = points_of(run, "throughput")
    if len({sends for sends, _ in found}) < 2:
        return None
    limits = run.manifest["limits"]
    kinds = [("tick", "Single tick", limits["tick"] / 1e6), ("direct", "Direct message", limits["direct"] / 1e6), ("group", "Group message", limits["group"] / 1e6), ("two_ticks", "Two ticks", 2000)]
    fig, axes = plt.subplots(1, 4, figsize=(15, 5), sharey=True)
    for ax, (key, title, limit) in zip(axes, kinds):
        dots = sorted((sends, quantile(w, key, 0.99) / 1000, verdict) for (sends, verdict), w in found.items())
        dots = [d for d in dots if not math.isnan(d[1])]
        steps = [d for d in dots if d[2] != "watched"]
        ax.plot([d[0] for d in steps], [d[1] for d in steps], color=P99, linewidth=1.5, zorder=1)
        for sends, value, verdict in dots:
            ax.scatter([sends], [value], s=90, color=LOOKS[verdict][0], marker=LOOKS[verdict][1], edgecolors=SURFACE, linewidths=1.5, zorder=3)
        tidy(ax, title, log=True)
        ax.set_xlim(0, 1.1 * max(sends for sends, _ in found))
        ax.xaxis.set_major_formatter(FuncFormatter(short))
        ax.set_xlabel("messages per second that were offered")
        goal(ax, limit, f"goal: {short(limit)} ms")
    axes[0].set_ylim(bottom=axes[0].get_ylim()[0] / 1.4)  # or the lowest points are cut in half
    axes[0].set_ylabel("p99 in milliseconds")
    verdicts(fig, {v for _, v in found})
    fixed = next(s["level"] for s in run.stages if s.get("phase") == "throughput")
    headline(fig, "Messages alone: how long users wait", f"{about(run)}. Always {fixed['users']:,} users and {fixed['pair_calls']:,} calls. Each point is a load that was held, without the minutes after a failure or a burst.")
    return fig


def connections_alone(run):
    mine = [s for s in run.stages if s.get("phase") == "connections"]
    if not mine:
        return None
    rate = mine[0]["level"]["sends_per_s"]
    first, last = mine[0]["from_s"], mine[-1]["to_s"]
    users = {}
    for x in run.lines:
        if first < x["elapsed_s"] <= last and abs(x["planned_rps"] - rate) <= 0.02 * rate:
            users[round(x["elapsed_s"] / WIDTH)] = x["users"]
    parts = []
    for title, unit, scale, signal, by, want in (
        ("Memory of a Connection server", "MB", 1 / 1e6, "service_memory", ("service",), "connection"),
        ("Connections of the fullest server", "", 1, "conn_open_most", (), None),
        ("Processors of all Connection servers", "in use", 1, "service_cpu", ("service",), "connection"),
        ("Busiest app machine", "% of its processors", 100, "host_cpu", ("cluster",), "app"),
    ):
        most = {}
        for key, values in run.signal(signal, *by).items():
            if want is None or key == (want,):
                for m, v in values:
                    if (i := round(m * 60 / WIDTH)) in users and not math.isnan(v):
                        most[i] = max(most.get(i, 0), v * scale)
        if most:
            parts.append((title, unit, most))
    if not parts:
        return None
    failed = [(s["from_s"], s["to_s"]) for s in mine if s["verdict"] == "missed"]
    fig, axes = plt.subplots(1, len(parts), figsize=(1.5 + 3.6 * len(parts), 4.8), squeeze=False)
    for ax, (title, unit, values) in zip(axes[0], parts):
        for bad, color in ((False, BLUE), (True, CRITICAL)):
            dots = [(users[i], v) for i, v in values.items() if any(a < i * WIDTH <= b for a, b in failed) == bad]
            ax.scatter([a for a, _ in dots], [b for _, b in dots], s=28, color=color, marker="X" if bad else "o", edgecolors=SURFACE, linewidths=0.6)
        tidy(ax, title, unit)
        ax.set_xlim(0, 1.05 * max(users.values()))
        ax.locator_params(axis="x", nbins=5)
        ax.xaxis.set_major_formatter(FuncFormatter(short))
        ax.set_xlabel("connected users")
    if failed:
        fig.legend(handles=[Line2D([], [], color=c, marker=m, linestyle="", label=n) for c, m, n in ((BLUE, "o", "healthy or growing"), (CRITICAL, "X", "in a failed stage"))], loc="upper right", ncols=2, bbox_to_anchor=(0.99, 0.985))
    headline(fig, "Connections alone: what a connected user needs", f"{about(run)}. Always {short(rate)} messages per second. Each dot is ten seconds.")
    return fig


def together(run):
    dots, taken = [], set()
    for s in run.stages:
        w = held(run, s) if s.get("phase") == "combined" and s["verdict"] in LOOKS else []
        if w:
            dots.append((w[-1]["g"].get("online", 0), total(w, "sent") / len(w) / WIDTH, s["verdict"], round(total_calls(w))))
            taken.add((s["level"]["users"], s["level"]["sends_per_s"]))
    skipped = [(x["level"]["users"], x["level"]["sends_per_s"]) for x in axis_of(run, "combined").get("skipped") or []]
    skipped = sorted({x for x in skipped if x not in taken})
    if not dots:
        return None
    ends = [((axis_of(run, name).get("best") or {}).get("level") or {}).get(key) for name, key in (("connections", "users"), ("throughput", "sends_per_s"))]
    right = 1.25 * max([d[0] for d in dots] + [ends[0] or 0])
    top = 1.25 * max([d[1] for d in dots] + [ends[1] or 0])
    near = [x for x in skipped if x[0] <= right and x[1] <= top]
    fig, ax = plt.subplots(figsize=(11, 6.5))
    ax.set_xlim(0, right)
    ax.set_ylim(0, top)
    for value, line, place, text in (
        (ends[0], ax.axvline, ((ends[0] or 0), 0.02), "best of the connections alone"), (ends[1], ax.axhline, (0.01, (ends[1] or 0)), "best of the messages alone"),
    ):
        if value:
            line(value, color=QUIET, linewidth=1.5, dashes=(6, 4), zorder=1)
            upright = line == ax.axvline
            ax.annotate(f"{text}: {value:,.0f}", place, xycoords=("data", "axes fraction") if upright else ("axes fraction", "data"), xytext=(-4, 0) if upright else (0, 4), textcoords="offset points", rotation=90 if upright else 0, ha="right" if upright else "left", va="bottom", color=QUIET, fontsize=8.5)
    if near:
        ax.scatter([a for a, _ in near], [b for _, b in near], s=110, facecolors="none", edgecolors=QUIET, linewidths=1.5, zorder=2)
    # The same load can come twice, so equal texts are written once, below each other.
    texts = collections.OrderedDict()
    for users, sends, verdict, calls_ in dots:
        ax.scatter([users], [sends], s=130, color=LOOKS[verdict][0], marker=LOOKS[verdict][1], edgecolors=SURFACE, linewidths=1.5, zorder=3)
        if not any(abs(a - users) < 0.03 * right and abs(b - sends) < 0.04 * top for a, b in texts):
            texts[users, sends] = f"{users:,} users, {sends:,.0f} messages/s, {calls_:,} calls"
    for (a, b), text in texts.items():
        left = a < 0.45 * right
        ax.annotate(text, (a, b), xytext=(11 if left else -11, 0), textcoords="offset points", ha="left" if left else "right", va="center", fontsize=9, bbox={"facecolor": SURFACE, "pad": 1, "linewidth": 0})
    ax.xaxis.set_major_formatter(FuncFormatter(short))
    ax.yaxis.set_major_formatter(FuncFormatter(short))
    ax.set_xlabel("users online")
    ax.set_title("Messages per second", pad=8)
    extra = [Line2D([], [], color=QUIET, marker="o", markerfacecolor="none", linestyle="", markersize=9, label="planned, not run")] if near else []
    verdicts(fig, {d[2] for d in dots}, extra)
    far = len(skipped) - len(near)
    more = f" {far} planned loads that were not run are higher than this picture." if far else ""
    headline(fig, "Everything together", f"{about(run)}. Points are measured.{more}")
    return fig


def total_calls(windows):
    """How many calls of two people there were, without the first two users."""
    return sum(total(windows, "call_active_ms_" + k) for k in ("direct_audio", "direct_video", "turn_audio", "turn_video")) / len(windows) / WIDTH / 1000


def what_arrives(run):
    """Whether everything that was offered is confirmed and delivered."""
    kind = {}
    for s in run.stages:
        for w in run.within(s):
            kind[w["i"]] = s["verdict"]
    dots = [(x["planned_rps"], x["ack_rps"], x["copies_rps"], kind.get(round(x["elapsed_s"] / WIDTH) - 1)) for x in run.lines if x["planned_rps"] > 0]
    dots = [d for d in dots if d[3] in LOOKS]
    healthy = [d for d in dots if d[3] == "met"]
    if len(dots) < 2 or not healthy:
        return None
    share = sorted(d[2] / d[0] for d in healthy)[len(healthy) // 2]
    most = max(d[0] for d in dots)
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.6))
    for ax, column, title, factor, text in ((axes[0], 1, "Confirmed", 1, "everything that was offered"), (axes[1], 2, "Delivered copies", share, f"{share:.2g} copies for each message")):
        for verdict in LOOKS:
            mine = [d for d in dots if d[3] == verdict]
            ax.scatter([d[0] for d in mine], [d[column] for d in mine], s=26, color=LOOKS[verdict][0], marker=LOOKS[verdict][1], edgecolors=SURFACE, linewidths=0.5, alpha=0.85)
        tidy(ax, title, "per second")
        ax.set_xlim(0, 1.05 * most)
        ax.plot([0, 1.05 * most], [0, 1.05 * most * factor], color=QUIET, linewidth=1.5, dashes=(6, 4), zorder=1, label=text)
        ax.legend(loc="upper left")
        ax.xaxis.set_major_formatter(FuncFormatter(short))
        ax.set_xlabel("messages per second that were offered")
    verdicts(fig, {d[3] for d in dots})
    headline(fig, "Offered, confirmed and delivered", about(run) + ". Each dot is ten seconds, in the color of its stage. Above the line: older messages come too.")
    return fig


def requests(run):
    """What a message needs from BookKeeper."""
    acks = {round(x["elapsed_s"] / WIDTH): x["ack_rps"] for x in run.lines}
    enough = 0.1 * max(acks.values(), default=0)
    fig, (ax,) = over_time(run, 1, 4.6)
    found = False
    for kind, color, name in (("changes", BLUE, "changes"), ("entries", ORANGE, "entries, each of which waits once for the disks")):
        points = [(m, v / acks[i]) for m, v in run.signal("store_work", "kind").get((kind,), []) if (i := round(m * 60 / WIDTH)) in acks and acks[i] >= max(enough, 1e-9) and not math.isnan(v)]
        # Where there are too few messages, the line has a gap.
        x, y, before = [], [], None
        for m, v in points:
            if before is not None and m - before > 2.5 * WIDTH / 60:
                x.append(m), y.append(math.nan)
            x.append(m), y.append(v)
            before = m
        if points:
            found = True
            ax.plot(x, y, color=color, label=name)
    if not found:
        plt.close(fig)
        return None
    tidy(ax, "For each confirmed message")
    ax.set_ylim(top=1.15 * ax.get_ylim()[1])
    legend(ax)
    phases(run, (ax,), ax)
    headline(fig, "What a message costs BookKeeper", f"{about(run)}. Only where at least {short(enough)} messages per second were confirmed.")
    return fig


def late(ax):
    """The limit of the rule late_copies of the monitor. Less than that is normal."""
    ax.axhline(5, color=QUIET, linewidth=1.2, dashes=(6, 4), zorder=1.5)
    ax.annotate("5 s: late", (1, 5), xycoords=("axes fraction", "data"), xytext=(-2, 3), textcoords="offset points", ha="right", va="bottom", color=QUIET, fontsize=8.5)


def waiting_work(run):
    """Work that waits, and how it gets less after too much load."""
    oldest, by_queue = {}, {}
    for signal, name, color in (("chat_oldest_task", "tasks of Chat", BLUE), ("kafka_oldest", "records of Kafka", ORANGE), ("outbox_oldest", "outboxes", AQUA)):
        mine = {}
        for points in run.signal(signal).values():
            for m, v in points:
                if not math.isnan(v):
                    mine[m] = max(mine.get(m, 0), v)
                    oldest[m] = max(oldest.get(m, 0), v)
        if mine:
            by_queue[name, color] = sorted(mine.items())
    if not oldest:
        return None
    much = [s for s in run.stages if s["verdict"] == "missed" or "burst" in s["name"] and s["verdict"] == "watched"]
    fig, axes = plt.subplots(2 if much else 1, 1, figsize=(12, 8.5 if much else 4.6), squeeze=False)
    top = axes[0][0]
    top.set_xlim(0, max(run.end / 60, 0.1))
    for (name, color), points in by_queue.items():
        top.plot([m for m, _ in points], [v for _, v in points], color=color, label=name, linewidth=1.6)
    for s in much:
        top.axvspan(s["from_s"] / 60, s["to_s"] / 60, color=LOOKS[s["verdict"]][0], alpha=0.15, linewidth=0)
    tidy(top, "Age of the oldest work that waits", "seconds")
    top.set_ylim(top=max(1.1 * top.get_ylim()[1], 8))
    late(top)
    top.set_xlabel("minutes since the start")
    legend(top)
    phases(run, (top,), top)
    if much:
        low, minutes = axes[1][0], 5
        colors = [BLUE, ORANGE, AQUA, YELLOW, P99, QUIET, CRITICAL, INK]
        for s, color in zip(much, colors):
            end = s["to_s"] / 60
            points = [(m - end, v) for m, v in sorted(oldest.items()) if -1 <= m - end <= minutes]
            low.plot([a for a, _ in points], [b for _, b in points], color=color, label=f"{s['name'].replace('_', ' ')} ({short(s['level']['sends_per_s'])}/s)")
        low.set_xlim(-1, minutes)
        low.axvline(0, color=QUIET, linewidth=1.5, dashes=(6, 4))
        tidy(low, "The same, after each burst and each failed load", "seconds")
        low.set_ylim(top=max(low.get_ylim()[1], 8))
        late(low)
        low.annotate("the load gets less", (0, 1), xycoords=("data", "axes fraction"), xytext=(5, -4), textcoords="offset points", va="top", color=QUIET, fontsize=8.5)
        low.set_xlabel("minutes since the end of the burst or of the failed load")
        low.legend(loc="upper left", bbox_to_anchor=(1.005, 1), borderaxespad=0, title="the first eight" if len(much) > len(colors) else None)
    headline(fig, "Work that waits, and how fast it gets less", about(run) + (". Red: a failed load. Orange: a burst." if much else ""))
    return fig


# --- The way to each limit --------------------------------------------------

SMALL = ("small step", "load in between", "failure near the limit")


def plain(value):
    """All digits: two small steps can be the same in thousands."""
    return f"{value:,.0f}" if value >= 100 else f"{value:.3g}"


def way(run, phase, key, unit, title):
    """Every load that was tried, in the order of time, and the part near the limit again, larger."""
    axis = axis_of(run, phase)
    tried = [s for s in run.stages if s.get("phase") == phase and s["verdict"] in LOOKS and run.steps.get(s["index"]) != "growing"]
    if not tried or not axis:
        return None
    level = lambda s: s["level"][key]
    of = lambda s: run.steps.get(s["index"]) or ""
    near = [s for s in tried if of(s) in SMALL + ("first failure", "long hold")]
    small = [s for s in tried if of(s) in SMALL]
    fig, axes = plt.subplots(1, 2 if small else 1, figsize=(14 if small else 11, 5.6), squeeze=False, width_ratios=(1, 1.5) if small else None)
    axes = list(axes[0])

    def draw(ax, stages_, names):
        ax.plot([m for s in stages_ for m in (s["from_s"] / 60, s["to_s"] / 60)], [level(s) for s in stages_ for _ in "ab"], color=GRID, linewidth=1.5, zorder=1)
        for s in stages_:
            color, marker, _ = LOOKS[s["verdict"]]
            a, b = s["from_s"] / 60, s["to_s"] / 60
            ax.plot([a, b], [level(s)] * 2, color=color, linewidth=3, solid_capstyle="butt", zorder=2)
            ax.scatter([(a + b) / 2], [level(s)], s=80, color=color, marker=marker, edgecolors=SURFACE, linewidths=1.5, zorder=3)
        for s, text, above in names:
            ax.annotate(text, ((s["from_s"] + s["to_s"]) / 120, level(s)), xytext=(0, 10 if above else -10), textcoords="offset points", ha="center", va="bottom" if above else "top", fontsize=9, zorder=4, bbox={"facecolor": SURFACE, "pad": 0.5, "linewidth": 0, "alpha": 0.85})
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: plain(v)))
        ax.grid(axis="x", visible=False)
        ax.set_xlabel("minutes since the start")
        ax.margins(x=0.09)

    first = next((s for s in tried if of(s) == "first failure"), None)
    second = next((s for s in tried if of(s) == "failure near the limit"), None)
    hold = next((s for s in reversed(tried) if of(s) == "long hold" and s["verdict"] == "met"), None)
    names = [(first, f"first failure\n{plain(level(first))}", True)] if first else []
    burst = next((s for s in tried if of(s) == "burst"), None)
    if burst:
        names.append((burst, f"burst\n{plain(level(burst))}", True))
    long = []
    if hold:
        took, wanted = ((hold["to_s"] - hold["from_s"]) / 60, run.holds.get(hold["index"], 0) / 60)
        short_ = took < 0.95 * wanted
        long = [(hold, f"long hold{', not complete' if short_ else ''}\n{plain(level(hold))} for {took:.3g}{f' of {wanted:.3g}' if short_ else ''} min", False)]
    draw(axes[0], tried, names + ([] if small else long))
    axes[0].set_ylim(0, 1.25 * max(level(s) for s in tried))
    axes[0].set_title(f"All loads that were tried ({unit})", pad=8)
    if small:
        begin = min(s["from_s"] for s in small)
        base = [s for s in tried if s["to_s"] <= begin and of(s) == "back to a healthy load"][-1:]
        shown = base + [s for s in tried if s["from_s"] >= begin and (s in near or level(s) >= min(map(level, small + base)))]
        lowest, highest_ = min(map(level, shown)), max(map(level, shown + ([first] if first else [])))
        room = (highest_ - lowest) or 1
        names = [(s, plain(level(s)), True) for s in shown if of(s) in SMALL[:2]] + long
        if base:
            names.append((base[0], f"held again\n{plain(level(base[0]))}", True))
        if second:
            names.append((second, f"second failure\n{plain(level(second))}", True))
        draw(axes[1], shown, names)
        axes[1].set_ylim(lowest - 0.12 * room, highest_ + 0.18 * room)
        if first:
            axes[1].axhline(level(first), color=QUIET, linewidth=1.5, dashes=(6, 4), zorder=1)
            axes[1].annotate(f"failed before: {plain(level(first))}", (0, level(first)), xycoords=("axes fraction", "data"), xytext=(4, 4), textcoords="offset points", color=QUIET, fontsize=9)
        axes[1].set_title(f"Near the limit, larger: the scale does not begin at 0 ({unit})", pad=8)
    verdicts(fig, {s["verdict"] for s in tried})
    best = (axis.get("best") or {}).get("level")
    end = f"Best healthy load: {plain(best[key])} {unit}." if best else "No load was healthy."
    headline(fig, title, f"{about(run)}. {end}" + ("" if small else " There were no small steps.") + " Loads are planned, results are measured.")
    return fig


def way_waves(run):
    return way(run, "waves", "users", "users", "The way to the limit of the waves")


def way_messages(run):
    return way(run, "throughput", "sends_per_s", "messages/s", "The way to the limit: messages alone")


def way_long(run):
    return way(run, "confirm", "sends_per_s", "messages/s", "The highest rates, held for long")


def way_connections(run):
    return way(run, "connections", "users", "users", "The way to the limit: connections alone")


def way_together(run):
    return way(run, "combined", "sends_per_s", "messages/s", "The way to the limit: everything together, shown by its messages")


# --- People, files and repairs ----------------------------------------------

FAMILY = ["fixed", "text", "photo", "video", "voice", "document", "sticker", "gif", "react", "rereact", "unreact", "edit", "delete"]  # talk.Family
SPOKEN = {"voice": "voice note", "sticker": "sticker, as a photo", "gif": "link to a GIF", "react": "reaction", "rereact": "another emoji", "unreact": "reaction taken back"}


def people(run):
    """What people should write and do, and what the phones have counted."""
    p = run.workload
    counted = {k for w in run.windows for k in w.get("n", {})}
    due = lambda name: total(run.windows, "due_" + name)
    everything = sum(due(f) for f in FAMILY[:8])
    if not p or not everything:
        return None

    def shares(rows):
        """(name, planned, count) to shares of their sum in percent."""
        whole = sum(due(n) for _, _, n in rows)
        return [(text, 100 * share, 100 * due(n) / whole if whole else math.nan) for text, share, n in rows if "due_" + n in counted]

    files = [(SPOKEN.get(FAMILY[k["family"]], FAMILY[k["family"]]), k["share"], FAMILY[k["family"]]) for k in p.get("files") or []]
    acts = [("answer", p["reply"], "reply"), ("forward", p["forward"], "forward"), ("reaction", p["react"], "react"), ("another emoji", p["react"] * p["rereact"], "rereact"),
            ("reaction taken back", p["react"] * p["unreact"], "unreact"), ("edit", p["edit"], "edit"), ("delete", p["delete"], "delete")]
    parts = [
        ("Lengths of texts (% of texts)", shares([(f"{c['name']}: {c['least']:,}–{c['most']:,} bytes", c["share"], "text_" + c["name"]) for c in p.get("texts") or []])),
        ("Files (% of files)", shares(files)),
        ("For 100 original messages", [(text, 100 * share, 100 * due(n) / everything) for text, share, n in acts if "due_" + n in counted]),
    ]
    parts = [x for x in parts if x[1]]
    if not parts:
        return None
    fig, axes = plt.subplots(1, len(parts), figsize=(5 * len(parts), 5), squeeze=False)
    for ax, (title, rows) in zip(axes[0], parts):
        for y, (_, planned_, measured) in enumerate(rows):
            ax.barh(y - 0.19, planned_, height=0.34, color="#c9c9c9")
            ax.barh(y + 0.19, measured, height=0.34, color=BLUE)
            for value, place in ((planned_, y - 0.19), (measured, y + 0.19)):
                ax.annotate(f"{value:.3g}", (value, place), xytext=(4, 0), textcoords="offset points", va="center", fontsize=8.5)
        ax.set_yticks(range(len(rows)), [r[0] for r in rows], color=INK, fontsize=9)
        ax.invert_yaxis()
        ax.set_xlim(0, 1.18 * max(max(r[1:]) for r in rows))
        ax.grid(axis="y", visible=False)
        ax.set_title(title, pad=8)
    fig.legend(handles=[Line2D([], [], color=c, linewidth=8, label=t) for c, t in (("#c9c9c9", "planned"), (BLUE, "measured"))], loc="upper right", ncols=2, bbox_to_anchor=(0.99, 0.985))
    headline(fig, "What people wrote and did", f"{about(run)}. The mix is our own assumption, not measured at a messenger.")
    return fig


def families(run):
    """How long each kind of message and action waits for its tick."""
    calm = [w for s in run.stages if s["verdict"] == "met" and run.steps.get(s["index"]) not in DRAINING for w in run.within(s)]
    rows = []
    for f in FAMILY:
        p95, p99 = (quantile(calm, "tick_" + f, q) / 1000 for q in (0.95, 0.99))
        if not math.isnan(p99):
            rows.append((SPOKEN.get(f, f), p95, p99))
    if not rows:
        return None
    fig, ax = plt.subplots(figsize=(11, 0.42 * len(rows) + 1.9))
    for y, (_, p95, p99) in enumerate(rows):
        ax.plot([p95, p99], [y, y], color=GRID, linewidth=3, zorder=1)
        ax.annotate(f"{p99:.0f}", (p99, y), xytext=(9, 0), textcoords="offset points", va="center", fontsize=9)
    for k, color, text in ((1, P95, "95 of 100 (p95)"), (2, P99, "99 of 100 (p99)")):
        ax.scatter([r[k] for r in rows], range(len(rows)), s=70, color=color, edgecolors=SURFACE, linewidths=1.5, zorder=3, label=text)
    limit = run.manifest["limits"]["tick"] / 1e6
    ax.axvline(limit, color=QUIET, linewidth=1.5, dashes=(6, 4), zorder=0)
    ax.annotate(f"goal for p99 of all messages: {limit:.0f} ms", (limit, 1), xycoords=("data", "axes fraction"), xytext=(-4, -2), textcoords="offset points", ha="right", va="top", color=QUIET, fontsize=8.5)
    ax.set_xlim(0, 1.15 * max([limit] + [r[2] for r in rows]))
    ax.set_yticks(range(len(rows)), [r[0] for r in rows], color=INK)
    ax.set_ylim(len(rows) - 0.4, -1.1)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("milliseconds until the single tick (measured)")
    fig.legend(*ax.get_legend_handles_labels(), loc="upper right", ncols=2, bbox_to_anchor=(0.99, 0.985))
    headline(fig, "Do some kinds of messages wait longer?", about(run) + ". Only healthy loads.")
    return fig


def repairs(run):
    """What was wrong and what was done about it. The report puts the same lines into a table."""
    cases, by_token = [], {}
    for e in run.repairs:
        at, target = e["elapsed_s"] / 60, (e.get("case") or e.get("order") or {}).get("target")
        well = "may grow again" in e["what"] or "well again" in e["what"] and "not " not in e["what"]
        lost = "given up" in e["what"]
        open_ = [c for c in cases if c["end"] is None and (target is None or c["target"] == target)]
        if e.get("case") and not open_ and not well and not lost:
            since = e["case"]["since_ns"] / 6e10
            open_ = [{"target": target, "why": e["case"]["why"], "from": since if since > 0 else at, "end": None, "well": False, "marks": []}]
            cases += open_
        if (o := e.get("order")) and open_ and o["token"] not in by_token:
            by_token[o["token"]] = open_[-1]
            open_[-1]["marks"].append((at, o["document"]))
        if (x := e.get("result")) and x["token"] in by_token and x["status"] != "running":
            by_token[x["token"]]["marks"].append((at, "answer"))
        if well or lost:
            for c in open_:
                c["end"], c["well"] = at, well
    if not cases:
        return None
    looks = {"diagnose": (BLUE, "o", "diagnosis ordered"), "restart": (INK, "^", "restart ordered"), "answer": (QUIET, "|", "answer")}
    fig, axes = plt.subplots(len(cases), 1, figsize=(12, 1.5 * len(cases) + 1.4), squeeze=False)
    for ax, c in zip(axes[:, 0], cases):
        end = c["end"] if c["end"] is not None else run.end / 60
        ax.barh(0, end - c["from"], left=c["from"], height=0.36, color="#c2eac8" if c["well"] else "#f6cece")
        ax.grid(visible=False)
        for at, what in c["marks"]:
            ax.scatter([at], [0], s=110, color=looks[what][0], marker=looks[what][1], zorder=3)
        room = max(end - c["from"], 0.5)
        ax.set_xlim(c["from"] - 0.08 * room, end + 0.3 * room)
        text = f"✓ well again after {room:.1f} min" if c["well"] else "✕ given up" if c["end"] is not None else "✕ not well until the end"
        ax.annotate(text, (end, 0), xytext=(6, 0), textcoords="offset points", va="center", fontsize=9)
        ax.set_ylim(-0.5, 0.5)
        ax.set_yticks([])
        name = " on ".join(x for x in (c["target"].get("service"), c["target"].get("host")) if x)
        ax.set_title(f"{name}: {c['why']}" if name else c["why"], fontsize=10)
    axes[-1][0].set_xlabel("minutes since the start; each case has its own scale")
    seen = {what for c in cases for _, what in c["marks"]}
    fig.legend(handles=[Line2D([], [], color=c, marker=m, linestyle="", markersize=9, label=t) for k, (c, m, t) in looks.items() if k in seen], loc="upper right", ncols=3, bbox_to_anchor=(0.99, 0.985))
    who = {e.get("operator") for e in run.repairs if e.get("operator")}
    proof = "The orders went over AWS Systems Manager." if who == {"ssm"} else "No test of AWS: the orders went to a fake or to a shell command, or it is not known to whom."
    headline(fig, "What was repaired, and how long it took", f"{about(run)}. {proof}")
    return fig


# --- A plan ----------------------------------------------------------------


def planned(rows):
    """A run that nobody has made yet. Everything in the picture says so."""
    levels = {"users": [], "active": [], "sends": [], "pair_calls": [], "group_rooms": []}
    before = rows[0]
    for r in rows:
        for name, points in levels.items():
            old, new = (x.get(name) or (x["users"] if name == "active" else 0) for x in (before, r))
            points += [(r["from_s"] / 60, old if r["ramp_s"] else new), ((r["from_s"] + r["ramp_s"]) / 60, new), (r["to_s"] / 60, new)]
        before = r
    fig, (users, sent, calls_) = plt.subplots(3, 1, figsize=(13, 10), sharex=True)
    series = [
        (users, "Users online", "", [("users", BLUE, "connected")]), (sent, "Messages", "per second", [("sends", BLUE, None)]),
        (calls_, "Calls at the same time", "", [("pair_calls", BLUE, "of two people"), ("group_rooms", ORANGE, "group calls")]),
    ]
    if any(a[1] != b[1] for a, b in zip(levels["users"], levels["active"])):
        # Only where it is something else, or one line hides the other.
        levels["active"] = [(x, n if n != u else math.nan) for (x, n), (_, u) in zip(levels["active"], levels["users"])]
        series[0][3].append(("active", ORANGE, "of them write and read"))
    if not any(n for _, n in levels["group_rooms"]):
        series[2][3].pop()
    end = rows[-1]["to_s"] / 60
    for ax, title, unit, parts in series:
        for name, color, text in parts:
            ax.plot([a for a, _ in levels[name]], [b for _, b in levels[name]], color=color, linewidth=1.7, dashes=(3, 1.2), label=text)
        tidy(ax, "Planned: " + title[0].lower() + title[1:], unit)
        ax.set_ylim(top=1.12 * ax.get_ylim()[1])
        ax.set_xlim(0, end)
        if len(parts) > 1:
            legend(ax)
        ax.text(0.5, 0.5, "PLANNED, NOT MEASURED", transform=ax.transAxes, ha="center", va="center", fontsize=30, fontweight="bold", color=QUIET, alpha=0.16, zorder=0)
        for r in rows:
            if r.get("added"):
                ax.plot([r["from_s"] / 60, r["to_s"] / 60], [0, 0], color=YELLOW, linewidth=5, solid_capstyle="butt", clip_on=False, zorder=4)
    bands((users, sent, calls_), [(r.get("phase") or "", r["from_s"] / 60, r["to_s"] / 60) for r in rows], users)
    calls_.set_xlabel("minutes since the start")
    added = sum(bool(r.get("added")) for r in rows)
    if added:
        fig.legend(handles=[Line2D([], [], color=YELLOW, linewidth=5, label="added by the search")], loc="upper right", bbox_to_anchor=(0.99, 0.985))
    sends = sum((r["to_s"] - r["from_s"] - r["ramp_s"]) * r["sends"] for r in rows)
    before = rows[0]
    for r in rows:
        sends += r["ramp_s"] * (before["sends"] + r["sends"]) / 2
        before = r
    headline(fig, "PLANNED, NOT MEASURED: the load of a run", f"{len(rows)} stages{f', {added} of them added by the search' if added else ''}; {end:.0f} minutes; {short(sends)} messages; up to {max(r['users'] for r in rows):,} users and {max(r['sends'] for r in rows):,.0f} messages per second")
    return fig


def draw_plan(source, out):
    try:
        rows = json.loads(pathlib.Path(source).read_text())
    except (OSError, json.JSONDecodeError) as e:
        sys.exit(f"{source}: {e}")
    if not isinstance(rows, list) or not rows:
        sys.exit(f"{source} has no stages")
    fig = planned(rows)
    fig.savefig(out, dpi=160)
    plt.close(fig)
    print(out)


CHARTS = [load, messages, waiting, first_pair, calls, services, database, zoom, waves, machines, problems]
# Only for a run that looks for more than one limit.
AXES = [whole_run, messages_alone, connections_alone, together, what_arrives, requests, waiting_work, way_waves, way_messages, way_long, way_connections, way_together, people, families, repairs]


def main():
    if len(sys.argv) == 4 and sys.argv[1] == "plan":
        draw_plan(sys.argv[2], sys.argv[3])
        return
    if not 2 <= len(sys.argv) <= 3:
        sys.exit(__doc__)
    run = Run(pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]) if len(sys.argv) == 3 else None)
    if not run.lines:
        sys.exit("the run has no numbers")
    out = run.folder / "charts"
    out.mkdir(exist_ok=True)
    axes = any(s.get("phase") for s in run.stages)
    for n, chart in enumerate(CHARTS + AXES if axes else CHARTS, 1):
        name = f"{n:02}-{chart.__name__.replace('_', '-')}"
        if axes and chart is waiting:
            print(f"{name}: left out, because the same rate came with different numbers of users; see messages-alone")
            continue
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
