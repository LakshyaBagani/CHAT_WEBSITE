# Load test

This plays real users against the backend, from two to as many as the machines can take. They connect, write to each other and in groups, send files, react, lose their connection, come back, and hold real calls with sound and pictures. It answers three questions:

1. **How much load** can the backend take while everything is still fast?
2. **What gives in first**, and why?
3. **Does every message arrive** exactly once and in order, also when it breaks?

It is a test tool for one project, not a product. The big run on AWS has not been made yet, so there are no results here.

## On a laptop

```sh
SMS_SENDER=dev make up                # the backend; no real SMS
test/load/local.sh pair               # 2 users, 4 minutes
test/load/local.sh small              # up to 300 users, 14 minutes
test/load/local.sh axes_small         # looks for three limits, one by one
uv run test/load/charts.py <run folder> <monitor folder>
```

Everything goes to `.load/<time>-<profile>/`. Begin with `report.md`. The tool and the backend share the processors of one computer here, so this shows that everything works, not how much the backend can take. A computer misses a goal early, and that is useful: it shows the way after a failure.

To see a repair, let the run start programs again that have ended, and stop one yourself:

```sh
test/load/local.sh axes_small -repair-command "test/load/local.sh repair"
docker stop chatapp-user-1            # in a second window
```

This uses Docker. It is no test of AWS, and the report says so.

## The plans

| Profile | Users | Messages a second | Calls | Time |
|---|---|---|---|---|
| `pair` | 2 | 0.2 | the two call each other | 0:04 |
| `small` | up to 300 | up to 20, a burst of 40 | 5 and a group call | 0:14 |
| `pilot` | up to 10,000 | up to 5,000 | 50 and a group call | 0:55 |
| `core` | up to 100,000 | up to 5,000, a burst of 10,000 | 1,000 and 10 group calls | 2:25 |
| `climb` | up to 150,000 | the same | the same | 3:00 |
| `break250` | up to 350,000 | up to 30,000, then waves up to 100,000 | up to 1,500 and 10 group calls | about 2:35 |
| `axes250` | up to 360,000 if everything is healthy | up to 60,000 if everything is healthy | up to 1,500 and 10 group calls | 4:15, and up to 2:00 more if the owner approves it |
| `axes_small` | up to 360 if everything is healthy | up to 60 if everything is healthy | 1 and a group call | the same way, much shorter |

All numbers in this table are planned. `load dry-run -profile <name>` shows a plan without any connection. For the two `axes` plans, `-if-sends`, `-if-users` and `-repair-at` show the way of a run against an invented backend with these limits. For the options of a run, see `load run -h`. The important ones:

- `-break`: random waves, each bigger than the one before, until something fails. `-seed` repeats them.
- `-go-on`: a missed goal does not end the run. It goes on until the backend confirms less than half of the messages for five minutes. Not for the two `axes` plans, which decide themselves.
- `-extra`: how much longer than the plan the two `axes` plans may last, for small steps, repairs and long holds. Without it, all that the owner has approved.
- `-expires`: when all machines are deleted. The load ends an hour before.
- `-reconnect`, `-pause`, `-skew`, `-stretch`: 10,000 phones lose their connection at once; the master of a Chat shard stops for a while; a few people get most messages; more messages at the top of `climb`.

## How a big run goes

`axes250` asks four questions about the same machines, one after the other. `axes_small` is the same for one computer.

| Part | What grows | What stays |
|---|---|---|
| Waves, then the reference | everything in the same proportion; then 20 minutes without a change | nothing |
| Messages alone | messages, after a burst of 2.5 times as many | users, calls |
| Connections alone | users who are only connected | messages, those who write them, calls |
| Everything together | all three | nothing |
| Recovery | nothing: back to the first two users | |

**Rows.** The agreed plan has 77 rows. All of them run only if everything is healthy, and nobody expects that. We expect the first limit at about 35,000 users and 1,400 messages a second (calculated, sure to a factor of 2). After each stage the package [search](search) decides what comes next.

**Small steps.** When a load of the plan fails:

1. The run goes back to the last healthy load at once, waits until it is healthy, and holds it once more.
2. It grows again by a tenth of the step of the plan: 500 messages a second or 2,500 users at the full size, less with a smaller crowd.
3. It stops at the second failure, or just below the load that has failed before.
4. It holds the best load for 15 to 20 minutes. If there is no time for that, the report says "confirmation incomplete".

**Work that waits.** After a burst, or after a load that was too much, the backend still has old work to do. Until that is done, also a good load looks bad. So the run waits before it judges the load again:

- After a burst, the load goes on for up to 10 minutes. This shows how long the backend needs.
- If work still waits then, there are half as many messages for 4 to 8 minutes.
- After that the load must be healthy. If it is not, it is too much.

**Accidents.** A step runs again, once for each load, if a program had ended in it, or if the load tool was too slow. The second time it counts.

A stage in which the load tool was too slow is *invalid*. It says nothing about the backend, so there are no small steps after it. The waves have no small steps either: they try loads in between.

The first two users alone are the lowest load. If it is not healthy, it is held once more, at most three times: a backend that has just started is slow at first.

**Repairs.** Overload is never repaired. There only less load helps. A program that has ended gets 60 seconds to come back by itself. Then the run looks at it, and starts it again once: the same container with the same settings and disks. One order at a time, one restart for each case, and two for each program in a run. Of Cassandra, Kafka and ZooKeeper only one server, and only if all others answer. Never a database that AWS runs, never a whole machine, and nothing after wrong data. Meanwhile the load does not grow. After ten minutes without success it does not grow any more in this run. On AWS the orders go over Systems Manager, which can do only these two things: look, and start again.

**Money and time.** A run on AWS does not start before the owner has written down the highest cost, the longest time and a reserve for the cleanup. 100 USD is only a note: the run writes down when the forecast passes it, and goes on. It stops growing when the forecast passes what was approved, or when nobody knows the cost any more. How to start such a run is in [deploy/aws](../../deploy/aws/README.md).

**If the controller crashes,** `load run -resume` goes on where it was. If the workers have been without it for more than a minute, they have stopped. Then the run ends in order, with its evidence, and does not count.

## What the people do

In the two `axes` plans they behave as on a day: short and long texts, answers, forwards, reactions, edits, deletes, photos, videos, voice notes and documents. Most write seldom, a few very much. All of it comes from one seed, so the same day can be played again. `workload.json` in the run folder has the whole mix.

**The mix is our own assumption. Nobody has measured it at a messenger.** The other plans send texts of one size.

Reactions, edits and deletes are sent and checked like messages, but they are never counted as messages.

## The goals

| | |
|---|---|
| Load that is really there | 99% of the planned users, messages and calls |
| Single tick | p99 at most 250 ms; 99.9% within 2 s without a second try |
| Message is shown | p99 at most 500 ms, in groups 1 s |
| Calls, each kind on its own | 99.5% with sound within 5 s, set-up p95 at most 2 s, at most 0.5% lost |
| Media | lost packets p95 at most 1%, jitter p95 at most 30 ms |
| Messages that are missing, doubled, in the wrong order, or with the wrong person | 0 |
| Double ticks for messages that did not arrive, and chats without one for a message that did | 0 |

Who is away for a few seconds because the tool wants it counts as online: phones that it has cut off to see them come back, and the empty place between two guests. With few calls, the one change of calls that is going on at the end of a stage is not held against the backend. One failed or dropped call of fewer than 200 is not either.

**PASS, FAIL or INVALID.** A load that is too much is what the run looks for, so it is no FAIL. Wrong or missing messages are one, and so is a backend that does not become healthy again. INVALID says that the tool itself did not do its part. A run that somebody stops by hand is a FAIL, because it has not shown everything.

Why the numbers can be trusted:

- **The load does not wait.** Each message has its time in the plan. If the backend is slow, the messages still come, and waiting counts from the planned time.
- **Percentiles are worked out at the end** from the counts of all workers, never as an average of percentiles.
- **Every phone writes down** what it has sent and seen. After the run, everybody comes online once more, and the audit compares both sides, message by message.

## How to read the report

`report.md` of an `axes` plan has the answers first:

1. **What the run was looking for:** one line for each question, then a table with what stayed the same, the best load, the first failure, and what ended the growth.
2. **The way to each limit:** the planned steps, the first failure, the small steps, the second failure, and how long the best load was held.
3. **Recovery and cost,** and the rows that were not run, with the reason.
4. **Repairs:** what was wrong, what was ordered, and how long it took.
5. **What people wrote and did,** next to the plan, and a table of what the backend has and what was tested.
6. **Stage by stage,** the audit, what became slow first, and errors in the logs. All other plans have only this part.

Each number is *measured* (counted in the run), *calculated* (worked out, such as the cost, which is not the bill) or *planned*.

| Word | Meaning |
|---|---|
| offered | messages that the plan wanted at this time |
| sent | messages that a phone has written, without repeats |
| confirmed | messages with a single tick |
| delivered | copies that connected phones have shown; one message has several |
| healthy | the load was there, and all goals were met |
| screen | healthy, but for less than 8 minutes: tried, not shown for long |
| confirmed load | the best one, held once more in one piece, and the audit found nothing wrong in it |

What ended the growth is one of these: `goal` (a goal was missed), `down` (a part did not work any more), `setting` (a configured limit), `load tool`, `money`, `time`, `safety` (disk space, waiting work, old numbers) or `top` (even the highest load was healthy). **Only the first two are limits of the backend.**

| File | What is in it |
|---|---|
| `report.md`, `report.json` | The summary |
| `stages.csv`, `stages.json` | Planned and measured numbers of each stage, side by side. A cell is empty if nothing was measured, never 0 |
| `result.json`, `decisions.jsonl` | Each check of each stage, and why the run went on or ended |
| `workload.json`, `repairs.jsonl`, `prices.json` | What people do; what was repaired; prices and what was approved |
| `run.jsonl`, `windows.jsonl` | All numbers in steps of 10 seconds, short and complete |
| `journal.jsonl` | What another controller needs to go on |
| `evidence/` | What each phone has sent and seen |
| `monitor/` | Signals of machines, services and databases, what was bad and when, and every log line |
| `charts/` | From `charts.py`, as PNG and SVG |

`report.md` hides addresses of machines and numbers of accounts. The other files do not: do not publish them as they are.

A run with invented numbers shows what all of this looks like:

```sh
LOAD_SAMPLE=/tmp/sample go test ./test/load/report -run 'TestSearchedRun$'
uv run test/load/charts.py /tmp/sample/run /tmp/sample/monitor
```

`load logs` searches the log lines of all machines:

```sh
load logs -in monitor -level error -kinds                       # which errors, and how often
load logs -in monitor -run <run> -stage burst -service chat     # one service in one stage
```

## What is not covered

- **Stickers and uploads of GIFs:** the backend does not have them. A sticker here is a small picture that is sent as a photo. A GIF is a link, which nobody opens, or a document.
- **Several devices of one person:** only in `test/e2e`.
- **Real phones and real networks.** The users are programs in the same data centre as the backend.
- **Push messages to phones.** Nothing is sent to Apple or Google.
- **More than one region, and the loss of a whole machine.** Only programs are started again.
- **How long it holds for days.** The longest hold is 20 minutes.
- **What a messenger really sees.** The mix is made up.

## The code

```mermaid
flowchart LR
  run["load run<br>steers and decides"] -- stages --> worker["load worker<br>plays thousands of users"]
  worker -- "numbers, evidence" --> run
  worker == "WebSocket, HTTP, WebRTC" ==> backend["The backend"]
  agent["load agent<br>on every machine"] -- "all log lines, machine metrics" --> monitor["load monitor<br>watches everything"]
  backend -- metrics --> prometheus[Prometheus] --> monitor
  monitor -- "stop!" --> run
```

All addresses are in `run.json`. Only private ones are allowed, so the load can never reach somebody else. Secrets come from the environment: `LOAD_TOKEN`, `LOAD_REDIS_PASSWORD` and `LOAD_POSTGRES_PASSWORD`. `load audit -fetch` gets the evidence after a crash of `load run`.

| Package | Job |
|---|---|
| [plan](plan), [fleet](fleet) | When there is how much load; who writes to whom |
| [talk](talk), [mediafile](mediafile) | What people write and do; real pictures, clips, voice notes and documents |
| [phone](phone), [calls](calls), [worker](worker) | The app of one user; its calls; thousands of them in one program |
| [stats](stats), [gate](gate) | Numbers in windows of 10 seconds; the goals |
| [evidence](evidence), [audit](audit) | What was sent and seen; the comparison |
| [search](search), [budget](budget), [repair](repair) | What comes next; what a run costs; what may be started again |
| [control](control), [site](site), [access](access) | The run; `run.json`; the token |
| [agent](agent), [host](host), [logs](logs) | Log lines and numbers of a machine; storing and searching lines |
| [monitor](monitor), [prom](prom) | Signals, [rules](monitor/rules.go) and incidents; Prometheus |
| [report](report) | The summary |
| [fake](fake) | A small backend for the tests, which can lose, double or delay on demand |
