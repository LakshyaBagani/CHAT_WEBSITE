# A load test on AWS

This makes the whole backend on AWS in Mumbai (`ap-south-1`), with machines that play the users, for a few hours. Then it deletes all of it. It is not a production setup.

> **Nothing here has run on AWS yet, and 200,000 users with 10,000 messages a second are not proven.** [What was checked](#what-was-checked) and what was not is at the end.

The question: do 200,000 people who are online at the same time get 10,000 messages a second saved for an hour, with the first tick of 99% of them within 250 ms? The way of the load and the rules are in [test/load](../../test/load/README.md).

## Sizes

Two fleets play the same load. **No run ever has more than 300 vCPUs**, with the workers and the control host. That is the limit of the owner. Terraform, `up.sh`, `placement.py`, `render.py` and the load tool each refuse more, and no option raises it. If the load does not fit, the software has to get better.

| Machines | bk300 | bk200 | vCPUs, bk300 | bk200 |
|---|---|---|---|---|
| App servers (`c7g.xlarge`): the gateway, all 8 services and the bridge to BookKeeper | 44 | 23 | 176 | 92 |
| Bookies (`r7g.xlarge`) | 6 | 6 | 24 | 24 |
| Kafka and ZooKeeper, which the bookies use too (`m7g.2xlarge`) | 5 | 3 | 40 | 24 |
| LiveKit and coturn (`c7g.xlarge`) | 4 | 4 | 16 | 16 |
| **The backend** | **59** | **36** | **256** | **156** |
| Workers, who write and call (`c7g.xlarge`) | 10 | 10 | 40 | 40 |
| Control host (`m7g.xlarge`): also Prometheus and Grafana | 1 | 1 | 4 | 4 |
| **All** | **70** | **47** | **300** | **200** |
| Chat shards | 44 | 23 | | |

**bk200** is for an account that may use only 200 vCPUs, which was the last limit seen, on 29 December. Then bk300 cannot start, and nothing here asks AWS for more.

**Not in these numbers: two services of AWS.** PostgreSQL 18.7 on RDS (`db.r7g.large`) and Valkey 9.1 on ElastiCache (`cache.r7g.large`) are one server each, with 2 vCPUs each that AWS runs. Whoever counts them too gets 304 and 204.

**Will it fit? By calculation: hardly.** At 65% use, the 256 vCPUs of the backend give 16.6 ms of processor time for each message at 10,000 a second, and the 156 of bk200 give 10.1. With all eight services, a laptop has needed more than that for each message. So expect that the run finds a limit below 10,000, and says which part was full.

**The number of shards is fixed before the first start** and never changes: the users of a shard are in its ledgers, and nothing moves them.

## What it costs

`./cost.sh` prints this, and `./cost.sh bk300` every line of it:

```
           an hour  planned hours  in all  of it logs  for 6 hours
bk300        10.95              5   65.31        4.20        76.26
bk200         7.70              5   47.39        4.01        55.09

USD with 18% tax, prices of 2026-12-29. The sums have 0.5 hours more, in which everything is deleted.
```

- The sums come from [prices.json](prices.json), not from AWS. It names the public web page of each price. Lines with a `*` have none for Mumbai today: their note says which number stands there. The real bill comes a day later. `up.sh` refuses prices that nobody has checked for 13 days.
- **Two prices are missing, and `up.sh` refuses until somebody has written them into [traffic.json](traffic.json)**: a GB through the endpoints of Systems Manager, and requests to KMS. `python3 traffic.py` shows every way that bytes take, with its fee. A way without a price is never counted as free.
- All machines are in one zone, so nothing is paid for traffic between zones.

### What you must approve

Nothing starts without three values in `settings.env`. They have no default. `arm.sh`, `up.sh` and the load tool name each one that is missing or makes no sense.

| | What it is | In `settings.env` or `prices.json` |
|---|---|---|
| `approved_max_cost_usd` | The most that a run may cost, with tax, until everything is deleted. At most 200 for bk300 and 80 for bk200: `up.sh` refuses more | You: `APPROVED_MAX_COST_USD` |
| `approved_max_runtime_seconds` | The longest that it may take, from `arm.sh` on: at least 18,000 | You: `APPROVED_MAX_RUNTIME_SECONDS` |
| `cleanup_cost_reserve_usd` | The part of the cost that is never spent on load, for the cleanup and for what AWS bills later | You: `CLEANUP_COST_RESERVE_USD` |
| `soft_budget_usd` | 100 for bk300, 40 for bk200. Above it there is one note, and nothing slows down | `prices.json` |
| `nominal_runtime_seconds` | 18,000 | `prices.json` |
| `guaranteed_cleanup_reserve_seconds` | 3,600, and never less: between the load and the deletion | `prices.json` |

`up.sh` counts what earlier runs with the same profile have cost, also those that stopped halfway. `.run/runs` on your computer is the list. Keep it.

### What somebody must have measured

Four more values in `settings.env` have no default either. The load tool plans with 98% of each and refuses to start if they are too small.

| | At least, for bk300 | For bk200 | What we know |
|---|---|---|---|
| `QUALIFIED_SERVER_USERS`: users of one app server | 4,662 | 8,918 | Nothing on a `c7g.xlarge` that also runs Chat and the bridge |
| `QUALIFIED_WORKER_USERS`: phones of one worker | 20,511 | 20,511 | 24,000 on a laptop. Not on a `c7g.xlarge` |
| `QUALIFIED_WORKER_SENDS`: messages a second of one worker | 1,031 | 1,031 | 4,000 on a laptop, with a stand-in for the backend |
| `QUALIFIED_WORKER_CALLS`: people in calls of one worker | 205 | 205 | Nothing |

## Before the first run

1. **The account** must be on the paid plan. A new one starts on the free plan, which has only [small machines](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html).
2. **The limits of the account.** `up.sh` asks AWS how many vCPUs it may use and which other machines run, before it makes anything. If it does not fit, or AWS does not answer, nothing is made.
3. **The computer.** Terraform 1.11 or later, the `aws` command (version 2), `jq`, Docker, Go, Python and `ssh`, and `uv` for the charts. `check.sh` looks at all of them first. A Mac with Apple chip builds the images for ARM directly; others need emulation, which is slow.
4. **The settings.** Copy `settings.example.env` to `settings.env` and fill it in. It names a profile of the `aws` command, or a file with a key (`AWS_KEYS_FILE`).
5. **The zone.** `PLACEMENT_ZONE` and `PLACEMENT_ZONE_ID` name the one place for everything. The id counts: the name can be another place in another account.
6. Run `./check.sh`. It takes a few minutes and needs no account. Its exit code is 0 only if every part was checked.
7. **The first machines of the account in Mumbai**, a day or more before. AWS may answer `PendingVerification` and look at a new account for minutes, [sometimes for 4 hours](https://access.redhat.com/solutions/6990100). `./first-machines.sh --approve-spend` starts one of each type, deletes them, and costs about 0.05 USD. It also shows whether the zone has each type.

Keep this folder until everything is deleted, and do not run `git clean` in it: Terraform's state is only here.

### The rights

In somebody else's account, or in one with other things in it, the profile should not have the rights of an administrator. This is all it needs, only in `ap-south-1`:

- **Make, change and delete what belongs to the test.** Everything has the tag `project=chat-load-test`. Buckets, databases, caches, functions, log groups, roles and the one login have names that begin with `chat-load-test`.
- **Make and delete two documents of Systems Manager and three endpoints.** The names of the documents begin with `chat-load-` and the run.
- **See lists** of machines, disks, networks, databases and caches. AWS cannot limit those to a tag. No script lists the roles or logins of the account. Buckets are listed by the beginning of their names, which needs `s3:ListAllMyBuckets`.
- **Make roles only with a limit.** Put the name of a policy into `PERMISSIONS_BOUNDARY` in `settings.env`; then every role and the login get it as their permissions boundary. The policy must allow what [guard/main.tf](guard/main.tf), [stack/iam.tf](stack/iam.tf), [stack/repair.tf](stack/repair.tf) and [stack/storage.tf](stack/storage.tf) give them. If it is empty, they have no such limit.

A profile may switch to a role with `role_arn` and `source_profile`. The session of a role ends after an hour, but Terraform and the `aws` command get a new one by themselves, also in the middle of a long `up.sh` or `down.sh`. This does **not** work with a session that was copied into variables like `AWS_SESSION_TOKEN`.

## On the day

All commands are for this folder of the laptop, plugged in and with the lid open, with Docker running and 50 GB free. The times are estimates. For bk200 say `--profile bk200`; everything else is the same.

| When | Command | What you must see before the next one |
|---|---|---|
| **The day before** | `./check.sh` | "All parts were checked and are right." |
| 0.05 USD | `./first-machines.sh --approve-spend` | "They are deleted.", and no "Not started" |
| | `./arm.sh --hours 6` | Type `yes`. "The switch works." |
| | `mvn --file ../../services/chat/bridge/pom.xml package`, then `./images.sh` | It ends without an error, after 2 GB of upload |
| All free questions to AWS | `./up.sh --profile bk300 --approve-spend` | The bill, and no "LOOK AT THIS FIRST". Press only ENTER: "Nothing was made." |
| **The day itself**, 0:00 | `./arm.sh --hours 5` | Type `yes`. "The switch works." |
| 0:02, it costs money | `./up.sh --profile bk300 --approve-spend` | 70 machines, 300 vCPUs, about 65 USD: type the name of the run. "Everything is made" |
| 0:30 | `./start.sh` | The first look, about 20 minutes, and then the plan |
| A second window | `ssh -F .run/ssh_config control`, there `live.sh` | Every 10 s: users, messages a second, delays, errors. Lines with `!` are decisions of the load tool |
| When the plan has ended, at the latest at 4:20 | `./export.sh`, on the laptop | "The report: ..." and "run down.sh now" |
| At once, in another window | `./down.sh` | "Nothing is left that is billed by the hour." |
| When `export.sh` is done | `./disarm.sh` | Type `yes`. After it no role, login, network or bucket is listed |

The load ends at 4:00 at the latest, and everything is deleted from 5:00 on, whatever you do.

**The run looks at itself first.** [start.sh](start.sh) checks with almost no load, one after the other:

| | What | It is a no if |
|---|---|---|
| 1 | The dead-man switch | It is not set for this run, its clock is off, or it does not see every machine |
| 2 | `ready.sh` | After 15 minutes something does not answer, or a shard has no master |
| 3 | The disks | One of a bookie, of Chat's index or of Kafka is not in Prometheus, or is 80% full |
| 4 | Every function, with the [end-to-end tests](../../test/e2e): login, messages, groups, files, profile photos, presence, blocks, pushes, calls | One test fails, or the most important ones did not run |
| 5 | Two people who write for 4 minutes | The audit finds a message that is lost, there twice or in the wrong order, or the load tool has another reason |

**If one says no, start.sh copies the logs to the bucket and deletes everything at once, without asking.** If only the connection breaks, it goes on. Once the plan has started, it deletes nothing any more. `test.sh` refuses to start the plan without a yes.

**If something is not in the zone**, `up.sh` deletes everything at once. It asks AWS where each machine, its subnet, PostgreSQL and Valkey really are. No other zone is tried, and no smaller fleet. If `up.sh` was called again for a run that was there already, it deletes nothing and says what to do.

`live.sh` shows numbers; for the graphs of the services, open http://localhost:3000 after `ssh -F .run/ssh_config -L 3000:127.0.0.1:3000 control`. The user is `admin`, and `sudo grep GRAFANA /opt/load-test/secrets/secrets.env` shows the password.

| | bk300 | bk200 |
|---|---|---|
| Making everything, and the first look | 0:50 | 0:50 |
| The accounts, and the load if all is healthy | 2:45 | 2:45 |
| The last messages, the audit, the report, the export | 0:25 | 0:25 |
| The deletion | 1:00 | 1:00 |
| **Hours for `arm.sh`** | **5** | **5** |

`./leftovers.sh` lists at any time what is still in the account.

## How it ends if nobody does anything

1. **Each machine** switches itself off at the expiry, and a machine that is off is deleted with its disks. It needs no network for this.
2. **The dead-man switch** ([guard/](guard)) is a small function in AWS. From the expiry on it starts every 5 minutes and deletes the machines, databases, caches, disks, addresses and endpoints that have both tags: `project=chat-load-test` and the exact `run_id`. Its rights allow nothing else. It does not wait for an export.
3. The bucket stays for this case. The control host copies the logs and numbers there every 5 minutes, also while a test runs, and `./export.sh` still downloads them after the machines are gone. AWS empties the bucket after 3 days.

The network, the roles and the bucket with the users' files cost nothing or cents. `./down.sh --force-lose-evidence` removes them.

`down.sh` lets the switch do the deleting, so each run tries it out.

## If something is wrong

Every machine can be reached: `ssh -F .run/ssh_config app-1`.

| What | Where to look |
|---|---|
| A machine does not get ready | `sudo cloud-init status --long`, `sudo journalctl -u cloud-final`. To repeat it: `cd /opt/load-test && sudo bash hosts/boot.sh app-1 <bucket> <run>` |
| A service | `sudo stack ps`, `sudo stack logs chat`. `stack` is `docker compose` with the files of this machine |
| The databases are not prepared | On `control`: `sudo bash /opt/load-test/hosts/jobs.sh s3://<bucket>/runs/<run>`. All jobs can be repeated |
| `up.sh` stopped halfway | It deletes everything by itself if it was the first call for the run. If not, it says what to do |
| `PendingVerification` | AWS looks at the account and sends a mail. Everything is deleted at once. A new `arm.sh` after the mail |
| `InsufficientInstanceCapacity` | The zone has no more machines of this type now. With the first call for a run, everything is deleted at once. Another zone is a new decision: `PLACEMENT_ZONE` and `PLACEMENT_ZONE_ID` |
| `up.sh` says nothing new for some minutes at `aws_instance` | The same: Terraform asks 9 times before it shows the error |
| This computer or its folder is gone | At the end time the switch deletes all that is billed by the hour. The rest costs nothing or cents and has to be deleted by hand in the console, in this order: the schedule and the function `chat-load-test-guard`, the network, two buckets, the login and the roles, all with names that begin with `chat-load-test`. Without that, `arm.sh` on another computer fails, because the names are taken |
| Your address has changed | Correct `settings.env` and repeat `up.sh` |
| The test shall end now | On `control`: `sudo pkill -f '^/usr/local/bin/load run'`, with the `^`. It ends in order, which takes some minutes, and `test.sh` still writes the report |
| What happened in the hour | On `control`: `as_load logs -in monitor -run runs/<run> -stage hold -level warn` |
| "THE LOAD NEVER BEGAN" | The lines above it say why. `ready.sh` shows whether all servers are well. Then the same `test.sh` again. The accounts are made anew, which takes about 20 minutes |
| `export.sh` says that something is missing, also the second time | `./down.sh --force-lose-evidence`. What was downloaded stays, and the bucket keeps its copy for 3 days, if you do not run `disarm.sh` |
| `load run` has crashed, also the third time | On `control`: `as_load audit -fetch run.json` gets the evidence from the workers. Then `as_load report -monitor monitor -close .` |

`as_load` starts the load tool as `test.sh` does. Paste this first:

```sh
as_load() {
  sudo systemd-run --quiet --pipe --wait --collect --uid=load --working-directory=/var/lib/load \
    --property=EnvironmentFile=/opt/load-test/secrets/load.env /usr/local/bin/load "$@"
}
```

## Why it is like this

**The network**

- **One zone.** It shows how fast the backend is, and not that it survives the loss of a zone: then all of it is gone.
- Only the control host has a public address, and only yours may log in. It alone reaches the ports with metrics, logs and login codes.
- **No load balancer.** The workers get the list of all gateways in `run.json` and spread their users over them.
- **No NAT gateway.** The machines reach S3 through a free endpoint and nothing else outside, except Systems Manager. That is enough for Docker, because the packages of Amazon Linux 2023 are in S3. The images come from the bucket.
- **Containers use the network of the machine.** This saves the address translation. Each service therefore has ports of its own: 80nn for HTTP, 90nn for gRPC and 91nn for metrics, see [hosts/app.compose.yaml](hosts/app.compose.yaml). Port 9500 of the bridge has no rule: only Chat on the same machine reaches it.

**The app servers**

- **All 8 services run on every server.** So all servers are equal, each service finds the others on its own machine, and one graph of one server shows them all. How the 7.6 GB of memory are divided is a calculation: [hosts/render.py](hosts/render.py).
- **Each shard has 3 candidates.** The servers are in groups of 3 or 4, and all in a group stand for the same shards. So the masters [even out by themselves](../../docs/LLD.md#3-shard-routing), one shard every 30 seconds, until no server has two. `ready.sh` waits for that.
- **The login limit** of the gateway is 5 a second for each address. A worker has thousands of users at one address, so workers get 1,000. `render.py` adds this to the local [envoy.yaml](../envoy/envoy.yaml); everybody else keeps the 5.
- **What was measured is on by itself:** `CHAT_LANES` and `CONN_LANES`, with which small calls and acknowledgements go together; `CHAT_RELAY`, with which a Chat server gives copies and ticks to the others itself; `CHAT_PLAIN_PROVES`, with which a write in BookKeeper shows that a server is still the master. Only the first one has a line in [settings.example.env](settings.example.env), and `up.sh` warns if it is false.
- **Four threads** for each Chat server (`CHAT_THREADS=4`), two for each Connection server and the gateway. Garbage collection in Chat takes up to 3.8 processors for half a second: with two threads a server stood still at about 157 messages a second, with four it did not. Measured on one machine with 470 messages a second, which is about 157 for each Chat server and 235 for each Connection server. **More is not measured:** `bk300` has about 227 for each server and `bk200` about 435.
- **Messages stay for 30 days** only with `KEEP_HISTORY=true`. It is off, and the report says which it was.

**BookKeeper**

- **Every entry goes to 3 bookies, and 2 must have it on their disk** before anybody is told that it is saved. There are 6, so that two may be away.
- **The load ends if a disk of a bookie, or the one with Chat's index, is 80% full.** A bookie itself takes nothing more at 95%.
- The journal has a small disk of its own: every write waits for it, and must not wait for the ledgers.
- **The bridge** is the Java program in [services/chat/bridge](../../services/chat/bridge). `images.sh` refuses another one than that which was measured.

**The other databases**

- **Valkey and not Redis**, because Presence needs `HPEXPIRE`. ElastiCache has it only in Valkey 9.
- **PostgreSQL** may take 4 services × 20 connections for each app server. All of them together would be many for a `db.r7g.large`; they open only what they need.
- **The Media service uses a fixed key pair**, not the role of the machine: its S3 client has no other way. The pair belongs to a login that can use one bucket, from this network, until the expiry. See [stack/storage.tf](stack/storage.tf).
- **PostgreSQL and the logs** never show the values of a statement.

**Repairs.** If a program of the backend has stopped, the load tool can start it again, over Systems Manager. [stack/repair.tf](stack/repair.tf) makes two documents, `diagnose` and `restart`, and nothing else can be ordered.

- Both take the name of a program from a fixed list, and a token of 8 to 64 small letters, digits and `-`. They only call [hosts/repair.sh](hosts/repair.sh), which checks both again and does something only once for a token.
- `diagnose` changes nothing. [hosts/clean.py](hosts/clean.py) takes out secrets, phone numbers and texts first.
- `restart` is `docker restart` of one container. Bookies and Kafka get 120 seconds to end cleanly. A run in which something was started again cannot meet the goal.
- The control host may order this only from the machines of the backend, by their ids and only with the tags of this run. Nobody can open a shell this way.
- If the load tool itself crashes, `test.sh` starts it again with `-resume` and the folder of the run, at most twice.

**Secrets.** Terraform makes them new for every run. Machines read them from the encrypted bucket, each kind only its own. They are not in the user data and in no output. Terraform's state on your computer has them too, so git ignores it.

## What was checked

None of it used an account. `./check.sh` repeats the table. It ends with 0 only if nothing was left out, and it always says that the full load was not run. `./check-files.sh` does its part for Envoy and Prometheus alone, on a computer without Terraform.

| Checked by `check.sh` | How |
|---|---|
| Both Terraform stacks: machines and disks as in `prices.json`, tags, who reaches whom, no visible secret, refusals | `terraform test` with a stand-in for AWS |
| A fleet of 304 vCPUs is refused | `terraform test` with a changed copy of `fleet.tf` |
| The switch deletes only with both tags, goes on after errors | Unit tests with stand-ins |
| `up.sh`, `arm.sh`, `start.sh`, `export.sh`, `down.sh` refuse when they should | The real scripts with stand-ins for `aws`, `terraform` and `ssh` |
| `repair.sh` refuses everything unknown, does nothing twice, and never shows a secret. A crash of the load tool goes on with the same run | The real scripts with stand-ins for Docker and the load tool |
| The files of every machine of both profiles | Made from Terraform's own output, then read by Compose, Envoy, Prometheus and the load tool |

The plan itself is checked by `load verify`, which is not a part of `check.sh`: all its 56 million messages one by one, and that every gate stops a bad number. See [the goal](../../test/load/README.md#the-goal).

| Not checked | What could happen |
|---|---|
| The load itself: 200,000 users, 10,000 messages a second | Everything. Only the run shows it |
| Anything of AWS itself: the rights of the roles, the network, times | The first look finds it, when all machines are paid for |
| The start of all machines with these files. An earlier layout with another store was rehearsed in containers on one computer | The first look fails, and everything is deleted |
| That the memory limits are enough for the users of one server | A container restarts; the agent reports it |
| That RDS lets us set all parameters | `up.sh` asks before it makes anything |
| `HPEXPIRE` on ElastiCache itself. It works with the image `valkey/valkey:9.1.5` | Presence fails, and `ready.sh` shows it |
| Systems Manager: that the agent of the machines finds the endpoints, and that these few rights are enough for it | `test.sh` refuses to start and names the machines |
| The price of `m7g.2xlarge`: it is twice that of the smaller one | The bill is higher |
| Whether an hour is enough for all after the load | What is not copied at the end is lost; the copies every 5 minutes are there |

## Files

| | |
|---|---|
| [guard/](guard) | The dead-man switch and the bucket: made first, removed last |
| [stack/](stack) | Everything else. [fleet.tf](stack/fleet.tf) has the sizes |
| [hosts/](hosts) | What runs on the machines: one compose file for each kind, [boot.sh](hosts/boot.sh), and [render.py](hosts/render.py), which makes the settings of a machine and `run.json` for the load tool |
| `*.sh` | The steps above. [managed-logs.sh](managed-logs.sh) is a part of `export.sh` |
