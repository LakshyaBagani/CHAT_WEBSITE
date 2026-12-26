# Load test

This plays real users against the backend, from two to as many as the machines can take. They connect, write to each other and in groups, send files, lose their connection, come back, and hold real calls with sound and pictures. It answers three questions:

1. **How much load** can the backend take while everything is still fast?
2. **What gives in first**, and why?
3. **Does every message arrive** exactly once and in order, also when it breaks?

## Try it on this computer

```sh
SMS_SENDER=dev make up                # the backend; no real SMS
test/load/local.sh pair               # 2 users, 5 minutes
test/load/local.sh small              # up to 300 users, 20 minutes
test/load/local.sh small -break       # then random waves that grow until something fails
uv run test/load/charts.py <run folder> <monitor folder>
```

Everything goes to `.load/<time>-<profile>/`; `report.md` is the summary. The tool and the backend share the processors of one computer here, so this shows that everything works, not how much the backend can take. For that there is [deploy/aws](../../deploy/aws/README.md).

## The parts

```mermaid
flowchart LR
  run["load run<br>steers and decides"] -- stages --> worker["load worker<br>plays thousands of users"]
  worker -- "numbers, evidence" --> run
  worker == "WebSocket, HTTP, WebRTC" ==> backend["The backend"]
  agent["load agent<br>on every machine"] -- "all log lines, machine metrics" --> monitor["load monitor<br>watches everything"]
  backend -- metrics --> prometheus[Prometheus] --> monitor
  monitor -- "stop!" --> run
```

| Command | What it does |
|---|---|
| `load dry-run` | Shows a plan minute by minute, without a connection |
| `load worker` | Plays users. It waits for `load run` |
| `load agent` | Follows the logs of all containers and of the system, and shows how busy the machine is |
| `load monitor` | Collects all logs, asks Prometheus every 10 seconds, notes what is slow, full or broken |
| `load run` | Makes the accounts, plays a plan, judges each stage, collects the evidence |
| `load audit` | Compares again what was sent with what arrived |
| `load report` | Writes the summary |
| `load logs` | Searches the log lines of all machines |

All addresses are in `run.json`. Only private ones are allowed, so the load can never reach somebody else. Secrets come from the environment: `LOAD_TOKEN`, which all parts share, `LOAD_REDIS_PASSWORD` and `LOAD_POSTGRES_PASSWORD`.

## The plans

| Profile | Users | Messages a second | Calls | Time |
|---|---|---|---|---|
| `pair` | 2 | 0.2 | the two call each other | 0:04 |
| `small` | up to 300 | up to 20, a burst of 40 | 5 and a group call | 0:14 |
| `pilot` | up to 10,000 | up to 5,000 | 50 and a group call | 0:55 |
| `core` | up to 100,000 | up to 5,000, a burst of 10,000 | 1,000 and 10 group calls | 2:25 |
| `climb` | up to 150,000 | the same | the same | 3:00 |
| `break250` | up to 350,000, exponentially | up to 30,000 step by step, then waves up to 100,000 | up to 1,500 | about 2:15 |

The load grows step by step. After each step the backend must meet all goals, or the climb ends. More can be added with options:

- `-break`: waves of random height and length, each bigger than the one before: slow swells, sudden jumps, flickering. They go on until something fails, or until the highest load or the longest time of the profile is reached. `-seed` repeats the same waves.
- `-go-on`: a missed goal does not end the climb. The run ends only when the backend fails: a crash, a service that does not answer, a full disk, processors that stay above 90%, or a message that is lost, doubled or out of order.
- `-skew`: a few users and groups get most of the messages.
- `-reconnect`: 10,000 phones lose their connection at once.
- `-stretch`: more messages at the top of `climb`.
- `-pause`: the master of a Chat shard is stopped for a while. It needs `-pause-command`, a shell command that stops it, waits less than a minute, and lets it go on. In the second half of the ten minutes everything must be fast again.

## The goals

| | |
|---|---|
| Load that is really there | 99% of the planned users, messages and calls |
| Single tick | p99 at most 250 ms; 99.9% within 2 s without a second try |
| Message is shown | p99 at most 500 ms, in groups 1 s |
| Calls, each kind on its own | 99.5% with sound within 5 s, set-up p95 at most 2 s, at most 0.5% lost |
| Media | lost packets p95 at most 1%, jitter p95 at most 30 ms |
| Messages that are missing, doubled, in the wrong order, or with the wrong person | 0 |

Some things only make sense for the whole run: the backend refused no message, every message was confirmed in the end, the call of the first two people worked, and at most 0.1% of the copies came late. A copy is late when a connected phone got it only at its next connection.

The run ends early when the backend is clearly overloaded for two minutes, when work piles up for five, when a program crashes, or when a disk is almost full: all rules are in [monitor/rules.go](monitor/rules.go). Ctrl-C ends it in order too, with all results.

**PASS, FAIL or INVALID.** INVALID says that the tool itself did not do its part, for example because a worker was too busy. Such a run says nothing about the backend. A run that somebody stops by hand is a FAIL, because it has not shown everything.

**If `load run` itself crashes,** the workers stop writing after twenty seconds without it, and keep their evidence. `load audit -fetch run.json -run <run folder>` gets it, compares both sides and writes a result. That is always INVALID, as nobody has judged the stages, but it says whether messages were lost. `load report` and `charts.py` work with everything that is there, and the report names what is missing.

## Why the numbers can be trusted

- **The load does not wait.** Each message has its time in the plan. If the backend is slow, the messages still come, as they do from real people, and waiting counts from the planned time.
- **Percentiles are worked out at the end** from the counts of all workers. An average of percentiles would mean nothing.
- **Every phone writes down** what it has sent and seen. After the run, everybody who was away comes online once more. Then the audit compares both sides, message by message.
- **Each kind of call is judged alone**, so good calls of one kind never hide bad ones of another.

## The results

| File | What is in it |
|---|---|
| `report.md`, `report.json` | The summary: each stage, the audit, what became slow first, errors in the logs |
| `result.json`, `decisions.jsonl` | Each check of each stage, and why the run went on or ended |
| `run.jsonl`, `windows.jsonl` | All numbers in steps of 10 seconds, short and complete |
| `evidence/` | What each phone has sent and seen |
| `monitor/monitor.jsonl` | About 75 signals of machines, services and databases, every 10 seconds |
| `monitor/incidents.jsonl` | What was bad, from when to when |
| `monitor/logs/<cluster>/<machine>/<service>` | Every log line |
| `charts/` | From `charts.py`, as PNG and SVG |

Some questions for the logs:

```sh
load logs -in monitor -level error -kinds                       # which errors, and how often
load logs -in monitor -run <run> -stage burst -service chat     # one service in one stage
load logs -in monitor -run <run> -from 12m -to 13m -host app-3  # one machine in one minute
load logs -in monitor -text 'slow request' -most 50
```

## The code

| Package | Job |
|---|---|
| [plan](plan), [fleet](fleet) | When there is how much load; who writes to whom |
| [phone](phone), [calls](calls), [worker](worker) | The app of one user; its calls; thousands of them in one program |
| [stats](stats), [gate](gate) | Numbers in windows of 10 seconds; the goals |
| [evidence](evidence), [audit](audit) | What was sent and seen; the comparison |
| [control](control), [site](site), [access](access) | The run; `run.json`; the token |
| [agent](agent), [host](host), [logs](logs) | Log lines and numbers of a machine; storing and searching lines |
| [monitor](monitor), [prom](prom) | Signals, rules and incidents; Prometheus |
| [report](report) | The summary |
| [fake](fake) | A small backend for the tests, which can lose, double or delay on demand |
