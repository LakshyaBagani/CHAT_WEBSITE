# A load test on AWS

This makes the whole backend on AWS in Mumbai (`ap-south-1`), with machines that play the users, for a few hours. Then it deletes all of it. It is not a production setup.

> Nothing here has run on AWS yet. [What was checked](#what-was-checked) and what was not is at the end.

| Machines | pilot | core | climb | break250 | break250x |
|---|---|---|---|---|---|
| Users | 10,000 | 100,000 | 150,000 | 350,000, or until the backend fails | the plan of break250 |
| App servers (`c7g.xlarge`): the gateway and all 8 services | 6 | 6 | 6 | 12 | 12 × `c8g.xlarge` |
| Chat shards | 6 | 6 | 6 | 12 | 12 |
| Cassandra (`r7g.xlarge`) | 3 | 3 | 3 | 6 | 18 × `r8g.xlarge` |
| Kafka and ZooKeeper (`m7g.xlarge`) | 3 | 3 | 3 | 3 | 3 × `m8g.xlarge` |
| LiveKit and coturn (`c7g.large`) | 2 | 2 | 2 | 2 | 2 × `c8g.large` |
| Workers that write (`c7g.xlarge`) | 2 | 6 | 9 | 18 | 8 × `m8g.xlarge` |
| Workers that call | 1 × `c7g.xlarge` | 3 × `c7g.2xlarge` | 3 × `c7g.2xlarge` | 4 × `c7g.2xlarge` | 3 × `c8g.2xlarge` |
| Control host (`m7g.xlarge`): also Prometheus and Grafana | 1 | 1 | 1 | 1 | 1 × `m8g.xlarge` |
| **All machines** | **18** | **24** | **27** | **46** | **47** |
| **vCPUs** | **68** | **104** | **116** | **196** | **196** |

Each profile also has PostgreSQL 18.7 on RDS (`db.r7g.large`) and Valkey 9.1 on ElastiCache (`cache.r7g.large`), both with a standby in a second zone. Everything else is in one zone. Each size can be changed: `up.sh … -var app_servers=8`, see [stack/variables.tf](stack/variables.tf). A run never has more than 200 vCPUs.

**break250x** plays the same plan as break250 with the same number of vCPUs, but they are where the work is. A message costs Cassandra more than all our services together, while a worker is almost idle: see [the sizes of break250x](#why-it-is-like-this). It uses the newer machines with Graviton4, and the larger `cache.r7g.xlarge`. If the zone has too few of the newer machines, `-var generation=7g` makes the same with those of Graviton3.

**axes250** has a fleet and a day of its own: see [axes250](#axes250).

## How Chat writes

`STORAGE_MODE` in `settings.env` says it for the whole life of a cluster. A cluster starts empty; another mode needs a new one. The report names the mode.

| | With a condition (4 waits for the disk on every copy) | Settings of Chat |
|---|---|---|
| `today` | Every change of a user's log | none |
| `split` | The same without ticks and finished tasks | `CHAT_SPLIT_*`, and `CHAT_FIX_TICK_IDS`, `_LINKED_WEBSITE`, `_CONFIRM_SKIPS`, `_COPY_ORDER` |
| `journal`, the default | Only what a user sends | the same and `CHAT_JOURNAL`, with which Chat itself turns on `CHAT_FIX_BLOCKED_TICKS` |

The tables of all modes are made before the first Chat server starts: `chat migrate`, a job of [hosts/jobs.sh](hosts/jobs.sh), runs all files of [migrations](../../services/chat/migrations).

## What it costs

`./cost.sh` prints this, and `./cost.sh pilot` every line of it:

```
           an hour  planned hours  in all  of it logs  for 6 hours
pilot         3.63            2.5   12.82        0.45        25.73
core          4.70            4.5   27.88        1.02        35.14
climb         5.06           4.75   31.70        1.06        37.92
break250      7.74              5   51.51        2.00        59.25
break250x     9.92              5   63.69        2.01        73.61
axes250       8.72              6   74.33        2.91        74.33

USD with 18% tax, prices of 2026-12-29. The sums have 0.5 hours more, in which everything is deleted.
```

- **The budget is 50 USD** unless `LOAD_TEST_BUDGET_USD` says something else. `up.sh` refuses when the forecast is 90% of it or more. The forecast is what all earlier runs have cost, also those that stopped halfway, and what this one costs until half an hour after its expiry.
- **The pilot fits into it. The pilot and a full run together do not**: they need a higher total.
- `.run/runs` on your computer is the list of runs from which `up.sh` counts. Keep it.
- **break250 and break250x need an approved total of their own.** `up.sh` refuses them until somebody sets one: `LOAD_TEST_BUDGET_USD=<total> ./up.sh …`. About 52 and 64 USD are expected. The upper limit is 6 hours, the longest that `arm.sh --hours` allows, with all prices with a `*` counted twice: about 67 and 88 USD for these two.
- [axes250](#axes250) does not use this budget. It has its own sums and limits.
- The sums come from [prices.json](prices.json), not from AWS. It names the public web page of each price. Lines with a `*` have none for Mumbai today: their note says which number stands there. They are about 15% of a full run. The real bill comes a day later: look at it before the second run. `up.sh` refuses prices that nobody has checked for 30 days.
- 100 GB a month to the internet are free, if the account has not used them. The table does not count on that.

### What you must approve

Nothing starts without three values in `settings.env`. They have no default. `arm.sh` and `up.sh` name each one that is missing or makes no sense, for every profile. The load tool of axes250 refuses to start without them too.

| | What it is | In `settings.env` or `prices.json` |
|---|---|---|
| `approved_max_cost_usd` | The most that a run may cost, with tax, until everything is deleted | You: `APPROVED_MAX_COST_USD` |
| `approved_max_runtime_seconds` | The longest that it may take, from `arm.sh` on. axes250 needs at least 21,600; **approve 28,800** | You: `APPROVED_MAX_RUNTIME_SECONDS` |
| `cleanup_cost_reserve_usd` | The part of the cost that is never spent on load, for the cleanup and for what AWS bills later | You: `CLEANUP_COST_RESERVE_USD` |
| `soft_budget_usd` | 100. Above it there is one note, and nothing slows down | `prices.json` |
| `nominal_runtime_seconds` | 21,600: 45 minutes for the setup, 4:15 for the plan, an hour for the rest | `prices.json` |
| `guaranteed_cleanup_reserve_seconds` | 3,600, and never less: between the load and the deletion | `prices.json` |

- What is approved on top of the 6 hours is for the setup that takes longer than 45 minutes, for small steps, repairs and long holds: with 28,800 seconds it is two hours, and it is never more than two. With only 21,600 the way ends early, because the setup takes about 1:15; `up.sh` warns.
- If `up.sh` ends with an error, repeat the same command. That works until the switch deletes everything, also in the last hour.
- axes250 adds load only while the forecast until everything is deleted is at most the approved cost without the reserve. The same rule is in `up.sh`, for every profile, and counts what earlier runs with the profile have cost.

## Before the first run

1. **The account** must be on the paid plan. A new one starts on the free plan, which has only [small machines](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html). Credits that are left [are used for later bills](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier-plans.html).
2. **The quota.** A new account may run only 5 vCPUs. Ask for more some days ahead: 128 are enough for all but break250 and break250x, which need 196, and axes250, which needs 200. `up.sh` checks this first. axes250 also needs 6,230 GB of gp3 disks, which is 6.1 TiB: usually 50 are allowed, but a new account can have less, and more than 5 is a request of its own (quota L-7A658B76 of the service `ebs`).

   ```sh
   aws service-quotas request-service-quota-increase --region ap-south-1 \
     --service-code ec2 --quota-code L-1216C47A --desired-value 128
   ```
3. **The computer.** Terraform 1.11 or later, the `aws` command (version 2), `jq`, Docker, Go, Python and `ssh`, and `uv` for the charts. `check.sh` looks at all of them first. A Mac with Apple chip builds the images for ARM directly; others need emulation, which is slow.
4. **The settings.** Copy `settings.example.env` to `settings.env` and fill it in. It names a profile of the `aws` command, or a file with a key (`AWS_KEYS_FILE`). See [the rights](#the-rights) for them, and [what you must approve](#what-you-must-approve).
5. **The code.** The services must know `REDIS_TLS`, `LOG_SLOW_MS`, `CHAT_BALANCE_AFTER`, `CHAT_FANOUT_CALLS` and `CHAT_JOURNAL`, and the load tool must be in `test/load`. `images.sh` refuses otherwise.
6. Run `./check.sh`. It takes a few minutes and needs no account.
7. **The first machines of the account in Mumbai**, a day or more before. AWS may answer `PendingVerification` and look at a new account for minutes, [sometimes for 4 hours](https://access.redhat.com/solutions/6990100). `./first-machines.sh --approve-spend` starts one of each type, also of those that only break250x has, deletes them, and costs about 0.05 USD. All together they need 44 vCPUs. It also shows whether the zone has each type.

Keep this folder until everything is deleted, and do not run `git clean` in it: Terraform's state is only here.

### The rights

In somebody else's account, or in one with other things in it, the profile should not have the rights of an administrator. This is all it needs, only in `ap-south-1`:

- **Make, change and delete what belongs to the test.** Everything has the tag `project=chat-load-test`. Buckets, databases, caches, functions, log groups, roles and the one login have names that begin with `chat-load-test`.
- **For axes250, make and delete two documents of Systems Manager and three endpoints.** The names of the documents begin with `chat-load-` and the run.
- **See lists** of machines, disks, networks, databases and caches. AWS cannot limit those to a tag. No script lists the roles or logins of the account. Buckets are listed by the beginning of their names, which needs `s3:ListAllMyBuckets`.
- **Make roles only with a limit.** Put the name of a policy into `PERMISSIONS_BOUNDARY` in `settings.env`; then every role and the login get it as their permissions boundary. The policy must allow what [guard/main.tf](guard/main.tf), [stack/iam.tf](stack/iam.tf), [stack/repair.tf](stack/repair.tf) and [stack/storage.tf](stack/storage.tf) give them. If it is empty, they have no such limit.

A profile may switch to a role with `role_arn` and `source_profile`. The session of a role ends after an hour, but Terraform and the `aws` command get a new one by themselves, also in the middle of a long `up.sh` or `down.sh`. This does **not** work with a session that was copied into variables like `AWS_SESSION_TOKEN`.

## On the day

The large run, all in this folder of the laptop, plugged in and with the lid open, with Docker running and 50 GB free. [A run](#a-run) explains each step. If a command fails, repeat it. Only `test.sh` starts a new test when one has ended. The times are estimates: none of this has run on AWS yet. For break250x say `--profile break250x`; everything else is the same, but it is 47 machines and costs more.

| When | Command | Takes | What you must see before the next one |
|---|---|---|---|
| **The day before** | `./check.sh` | 5 min | "All is well." |
| 0.05 USD | `./first-machines.sh --approve-spend` | 5 min | "They are deleted.", and no "Not started" |
| | `./arm.sh --hours 6` | 2 min | Type `yes`. "The switch works." |
| | `./images.sh` | 20 min, 2 GB of upload | It ends without an error |
| All free questions to AWS | `LOAD_TEST_BUDGET_USD=180 ./up.sh --profile break250 --approve-spend` | 3 min | The bill, up to 60 USD, and no "LOOK AT THIS FIRST". Press only ENTER: "Nothing was made." |
| **The day itself**, 0:00 | `./arm.sh --hours 5` | 2 min | Type `yes`. "The switch works." |
| 0:05, it costs money | `LOAD_TEST_BUDGET_USD=180 ./up.sh --profile break250 --approve-spend` | 25 min | About 52 USD, 46 machines, mode journal, no "LOOK AT THIS FIRST": type the name of the run. "Everything is made" |
| 0:30 | `ssh -F .run/ssh_config control` | | The prompt. If it is refused: again in a minute |
| There | `ready.sh --wait` | 8 min | "All ... parts answer." |
| 0:40, there | `test.sh -go-on` | 1 to 4 h | "preparing" for half an hour, then the load. At the end: "The test has ended". Ctrl-C ends only the lines, not the test |
| 1:15, a second window | `ssh -F .run/ssh_config -L 3000:127.0.0.1:3000 control` | | The prompt |
| There | `live.sh` | | Every 10 s: users, messages a second, delays, errors. Lines with `!`: what is wrong. The test goes on by itself |
| When the test has ended, at the latest at 4:40 | `./export.sh`, on the laptop | 10 min | "The report: ..." and "run down.sh now". Then it downloads 10 to 20 GB: leave it |
| At once, in another window | `./down.sh` | 20 min | "Nothing is left that is billed by the hour." |
| When `export.sh` is done | `uv run ../../test/load/charts.py evidence/*/runs/* evidence/*/monitor` | 2 min | The charts are next to the report |
| Last | `./disarm.sh` | 2 min | Type `yes`. After it no role, login, network or bucket is listed |

The load ends at 4:00 at the latest, and everything is deleted from 5:00 on, whatever you do. If the test has not ended at 4:40, run `export.sh` all the same: it saves what there is.

## axes250

Four questions in one run, on one fleet: waves up to 250,000 users with 10,000 messages a second, then the limit of the messages alone, of the connections alone, and of everything together. Expected is a limit far below that, at about 35,000 users and 1,400 messages a second (calculated, sure to a factor of 2). What comes next depends on what has happened.

**The fleet** is fixed. `up.sh … -var` cannot change a size or a type of it: Terraform refuses before anything is made.

| Machines | | vCPUs |
|---|---|---|
| App servers, 12 shards | 12 × `c7g.xlarge` | 48 |
| Cassandra, each with 320 GB for data and 25 GB for the commit log | 12 × `r7g.xlarge` | 48 |
| Kafka and ZooKeeper | 3 × `m7g.xlarge` | 12 |
| LiveKit and coturn | 2 × `c7g.large` | 4 |
| Workers that write | 15 × `c7g.xlarge` | 60 |
| Workers that call | 3 × `c7g.2xlarge` | 24 |
| Control host, with 200 GB for the evidence | 1 × `m7g.xlarge` | 4 |
| **All 48** | | **200** |

These are all vCPUs that the account has. So nothing else may run: no old run, no `first-machines.sh`. `up.sh` counts the machines of the whole account, also those that still switch off, and refuses.

`run.json` has the most that each part can take: 30,000 connections a server (`CONN_MAX`); 24,000 users and 4,100 messages a second a worker that writes; 1,000 people a worker that calls. The run raises nothing above 98% of that: 60,270 messages a second for the 15 workers, and the plan has rows up to 60,000. The two numbers of a worker come from a laptop: in a Linux container, with a stand-in for the backend, one worker sent 4,000 messages a second with 1 of 4 processors and held 24,000 phones. **Nobody has measured them on a `c7g.xlarge`.** If a worker is full there, the run says so and does not call it a limit of the backend.

**The disks of Cassandra.** If everything passes, each server has about 220 GB (calculated), some a tenth more, and Cassandra needs about 30 GB to compact. The load tool adds nothing once a disk will be 80% full before the end. So 200 GB are too few, and 320 is the smallest size that does not end the run: 12 × 120 GB more, which costs 1.40 USD for 6.5 hours and 1.83 for 8.5.

**The clock.** `arm.sh --approved` starts it. This is for 6 hours. With more, the times from 5:00 on are later by as much.

| Time | |
|---|---|
| 0:00 to 0:45 | Setup. By the times of [the day](#on-the-day) it takes about 1:15. What is over 0:45 is taken from the load |
| to 5:00 at the latest | The load, at most 4:15. The end does not move, however long the setup took |
| 5:00 to 5:30 | The last answers, the audit, the report, `export.sh` |
| 5:30 to 6:00 | `down.sh` |
| 6:00 | The dead-man switch deletes what is still there |

The end comes from the time of the switch in `fleet.json`: `test.sh` gives it to the load tool, which ends the load an hour before. For this profile `test.sh` refuses to start without it. The switch has the approved time itself and needs neither the control host nor the load tool.

**The money**, in USD with tax. The hours are from `up.sh` until the switch has deleted everything, half an hour after the end. Each half hour that `down.sh` is earlier saves about 4 USD:

| | Hours | USD | All prices with a `*` twice as high |
|---|---|---|---|
| Expected: about 20 million messages | 6.5 | 61 | 69 |
| Expected, with two hours more at the limit: 30 million | 8.5 | 79 | 90 |
| Everything passes: 221 million messages | 6.5 | 75 | 93 |
| Everything passes, and it takes two hours more | 8.5 | 92 | 113 |

- An hour more costs 8.72 USD. Most of it is for the machines and databases: messages, files and evidence are 14 USD, even if everything passes. The texts have 530 bytes on average and the files 1.2 MB. Files cost almost nothing, because the way to S3 is free.
- **How to find your three values.** The run and the reserve must fit into the approved cost. `up.sh` counts as if everything passes. The last column shows how wrong the prices without a source can be, so the difference between the two columns is a sensible reserve: 19 USD for 6.5 hours, 21 for 8.5. This is a calculation and no approval.
- The control host has the prices, the real machines and the approval in `/var/lib/load/budget.json`, made from [prices.json](prices.json), `settings.env` and Terraform's own count. The forecast has the last hour and the deletion in it, and what earlier runs with axes250 have cost.
- `up.sh` refuses prices that are older than 13 days. The load tool refuses them after 14.

**Repairs.** If a program of the backend has stopped, the load tool can start it again, over Systems Manager. [stack/repair.tf](stack/repair.tf) makes two documents, `diagnose` and `restart`, and nothing else can be ordered.

- Both take the name of a program from a fixed list, and a token of 8 to 64 small letters, digits and `-`. They only call [hosts/repair.sh](hosts/repair.sh), which checks both again and does something only once for a token.
- `diagnose` changes nothing. It shows the state of the container, disk, memory and the last 50 lines. [hosts/clean.py](hosts/clean.py) takes out secrets, phone numbers and texts first.
- `restart` is `docker restart` of one container. Cassandra and Kafka get 120 seconds to end cleanly.
- The control host may order this only from the machines of the backend, by their ids and only with the tags of this run. PostgreSQL, Valkey, the workers and the control host itself can never be a target. The machines may only answer: nobody can open a shell this way.
- The three endpoints in the network cost 0.05 USD an hour together. The switch deletes them too.
- If the load tool itself crashes, `test.sh` starts it again with `-resume` and the folder of the run, at most twice.

**The commands.** The day before is the same as for [break250](#on-the-day), with the profile axes250. The three values of [what you must approve](#what-you-must-approve) are in `settings.env`. The times are for 6 hours.

| When | Command | What you must see before the next one |
|---|---|---|
| 0:00 | `./arm.sh --approved` | "The switch works." |
| At once, it costs money | `./up.sh --profile axes250 --approve-spend` | 48 machines, about 74 USD (92 for 8 hours), your approval, mode journal, no "LOOK AT THIS FIRST": type the name of the run |
| 0:30 | `ssh -F .run/ssh_config control`, there `ready.sh --wait` | "All ... parts answer." |
| There, at once | `test.sh` | "preparing", then the load |
| A second window | `live.sh` | The numbers, and lines with `!` for each decision |
| When it has ended, at the latest at 5:20 | `./export.sh`, on the laptop | "run down.sh now" |
| At once, in another window, at the latest at 5:30 | `./down.sh` | "Nothing is left that is billed by the hour." |
| When `export.sh` is done | `./disarm.sh` | Type `yes` |

## A run

All commands are for this folder.

**1. Images.** Only once for each version of the code. The first command also makes the bucket for them, the second uploads about 2 GB.

```sh
./arm.sh --hours 6
./images.sh
```

**2. The dead-man switch.** The clock starts here, and the time cannot be moved later.

```sh
./arm.sh --hours 2.5
```

| | pilot | core | climb | break250, break250x | axes250 |
|---|---|---|---|---|---|
| The plan of the load tool | 0:55 | 2:25 | 3:00 | about 2:35 | at most 4:15 |
| Before it: making everything, and the accounts | 0:30 | 0:40 | 0:45 | 1:05 | 0:45 planned |
| After it: last messages, audit, report, export | 0:20 | 0:20 | 0:20 | about 1:00 | 1:00 |
| **Hours for `arm.sh`** | **2.5** | **4.5** | **4.75** | **5** | **6**, or more with `--approved` |

The load always ends one hour before `arm.sh`'s time, also if the plan is not over. So with 5 hours `test.sh` should start in the first 45 minutes: the accounts take half an hour more.

Optional parts of the plan take longer: `-skew` and `-reconnect` 10 minutes each, `-stretch` 20, `-break` up to 20. `load dry-run -profile climb -skew` shows any plan without a connection.

**3. The machines.** This shows what will be made and what it costs, and asks. The databases take 10 to 15 minutes; the machines come after them.

```sh
./up.sh --profile pilot --approve-spend
```

**4. Wait until all is up.** About 8 minutes. `ready.sh` names what is missing.

```sh
ssh -F .run/ssh_config control
ready.sh --wait
```

**5. The test**, on the control host. [test.sh](hosts/test.sh) is a service of the system, so it goes on if the connection breaks. `sudo journalctl -fu load-test` shows its lines again.

```sh
test.sh                       # or with optional parts: test.sh -skew -reconnect
test.sh -go-on                # break250: until the backend fails, not only until it is slow
```

It does this in `/var/lib/load`:

1. `systemctl start load-monitor`, which is `load monitor -config run.json -out monitor`
2. `load run -config run.json`. The plan comes from the profile of the fleet
3. `systemctl stop load-monitor`. It first fetches the last log lines, for up to 2 minutes
4. `load report -monitor monitor -close .`. This writes `report.md` and last `export.json`, which says that all files are complete

`live.sh` shows the numbers of the test in a second window: users, messages a second, delays and trouble, one line every 10 seconds. For the graphs of the services, open http://localhost:3000 after `ssh -F .run/ssh_config -L 3000:127.0.0.1:3000 control`. The user is `admin`, and `sudo grep GRAFANA /opt/load-test/secrets/secrets.env` shows the password.

**6. Save everything.** This copies the logs, metrics and evidence into `evidence/<run>`, also the logs of RDS. It says what is missing, if something is. The report comes first. Once it says that the machines are not needed any more, `down.sh` can run in a second window while the rest is downloaded.

```sh
./export.sh
```

**7. Delete everything.** `down.sh` refuses if step 6 is missing. After the last run, `disarm.sh` removes the switch and the bucket too.

```sh
./down.sh
./disarm.sh
```

`./leftovers.sh` lists at any time what is still in the account.

## How it ends if nobody does anything

1. **Each machine** switches itself off at the expiry, and a machine that is off is deleted with its disks. It needs no network for this.
2. **The dead-man switch** ([guard/](guard)) is a small function in AWS. From the expiry on it starts every 5 minutes and deletes the machines, databases, caches, disks, addresses and endpoints that have both tags: `project=chat-load-test` and the exact `run_id`. Its rights allow nothing else. It does not wait for an export.
3. The bucket stays for this case. The control host copies the logs and numbers there every 5 minutes, also while a test runs, and `./export.sh` still downloads them after the machines are gone. AWS empties the bucket after 3 days.

The network, the roles and the bucket with the users' files cost nothing or cents. `./down.sh --force-lose-evidence` removes them.

`down.sh` lets the switch do the deleting, so each run tries it out. To see its clock work as well, let the pilot run into its expiry once and read `aws logs tail /aws/lambda/chat-load-test-guard`.

## If something is wrong

Every machine can be reached: `ssh -F .run/ssh_config app-1`.

| What | Where to look |
|---|---|
| A machine does not get ready | `sudo cloud-init status --long`, `sudo journalctl -u cloud-final`. To repeat it: `cd /opt/load-test && sudo bash hosts/boot.sh app-1 <bucket> <run>` |
| A service | `sudo stack ps`, `sudo stack logs chat`. `stack` is `docker compose` with the files of this machine |
| The databases are not prepared | On `control`: `sudo bash /opt/load-test/hosts/jobs.sh s3://<bucket>/runs/<run>`. All jobs can be repeated |
| `up.sh` stopped halfway | The same command again goes on, or `./down.sh --force-lose-evidence` |
| `PendingVerification` | AWS looks at the account and sends a mail. The databases cost about 1 USD an hour until then. If it takes more than half an hour: `down.sh --force-lose-evidence`, and a new `arm.sh` after the mail |
| `InsufficientInstanceCapacity` | The zone has no more machines of this type now. The same `up.sh` again asks for those that are missing. If that does not help: `down.sh --force-lose-evidence`, a new `arm.sh`, and `up.sh … -var zone=ap-south-1b -var standby_zone=ap-south-1a` |
| `up.sh` says nothing new for some minutes at `aws_instance` | The same: Terraform asks 9 times before it shows the error |
| This computer or its folder is gone | At the end time the switch deletes all that is billed by the hour. The rest costs nothing or cents and has to be deleted by hand in the console, in this order: the schedule and the function `chat-load-test-guard`, the network, two buckets, the login and 8 roles, all with names that begin with `chat-load-test`. Without that, `arm.sh` on another computer fails, because the names are taken |
| Your address has changed | Correct `settings.env` and repeat `up.sh` |
| The test shall end now | On `control`: `sudo pkill -f '^/usr/local/bin/load run'`, with the `^`. It ends in order, which takes some minutes, and `test.sh` still writes the report |
| What happened at the peak | On `control`: `as_load logs -in monitor -run runs/<run> -stage peak -level warn` |
| "THE LOAD NEVER BEGAN" | The lines above it say why. `ready.sh` shows whether all servers are well. Then the same `test.sh` again. The accounts are made anew, which takes half an hour |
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

- Only the control host has a public address, and only yours may log in. It alone reaches the ports with metrics, logs and login codes.
- **No load balancer.** The workers get the list of all gateways in `run.json` and spread their users over them.
- **No NAT gateway.** The machines reach S3 through a free endpoint and nothing else outside, except Systems Manager with axes250. That is enough for Docker, because the packages of Amazon Linux 2023 are in S3. The images come from the bucket.
- **Containers use the network of the machine.** This saves the address translation for up to 30,000 connections a server. Each service therefore has ports of its own: 80nn for HTTP, 90nn for gRPC and 91nn for metrics, see [hosts/app.compose.yaml](hosts/app.compose.yaml).

**The app servers**

- **All 8 services run on every server**, also those that need only 2 copies. So all servers are equal, each service finds the others on its own machine, and one graph of one server shows them all. The memory limits add up to 7.5 of 7.6 GB.
- **Each shard has 3 candidates.** The servers are in groups of 3 or 4, and all in a group stand for the same shards. So the masters [even out by themselves](../../docs/LLD.md#3-shard-routing), one shard every 30 seconds, until no server has two. `ready.sh` waits for that.
- **Chat gives copies to others with 128 calls at a time and in 256 lanes**, and not 16 and 64 as on one computer; with `journal` with 256 calls. A call to another machine takes longer. All are first guesses: `chat_fanout_wait_seconds` shows whether they are too low.
- **The login limit** of the gateway is 5 a second for each address. A worker has thousands of users at one address, so workers get 1,000. `render.py` adds this to the local [envoy.yaml](../envoy/envoy.yaml); everybody else keeps the 5. Its limit of 50,000 connections is enough for the 29,167 a server of break250.

**The workers**

- **2 that write are enough for the pilot.** In a container with 4 processors on a Mac, 5,000 users with 2,500 messages a second took 0.6 of them, and 16,700 users with 1,667, as in the burst of `core`, took 0.5. Those of AWS are slower, but even at a third of the speed a worker is below 50%. From 70% on, a run would be invalid.

**The sizes of break250x.** Calculated from measurements on one computer, not measured on AWS.

- **18 Cassandra nodes, not 6.** With the journal, one message of the plan is 1 write with a condition and about 12 without. That is roughly 13 ms of processor time on that computer for all three copies, and about 10 ms for the gateway, Connection, Chat and the other services together. A processor of AWS needs up to twice as long. So 6 nodes are full at some 700 messages a second. 18 of the newer ones are full at some 2,600, and the 12 app servers at about the same: more of the one would only make the other the limit.
- **8 workers that write, not 18.** At 115,000 users they need about 6 of their 32 processors, also in a wave. At 350,000 users each has 43,750 connections, more than was ever tried, so they have 16 GB of memory.
- **3 workers that call, not 4**, because each is about a quarter faster.
- **A larger Valkey.** Each user causes about 0.2 requests a second, each with a few commands, and one thread runs them all. From an `xlarge` on, ElastiCache does [TLS outside this thread](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/CacheNodes.SupportedTypes.html).

**The databases**

- **Cassandra's commit log has a small disk of its own.** A write waits for it, and must not wait for compactions. No extra IOPS are bought: an `r7g.xlarge` or `r8g.xlarge` cannot use more than two disks have for free.
- **Cassandra has 128 threads that write and works on 256 requests at a time**, not 32 and 128. These threads mostly wait for the commit log, and on one computer the 32 were what was full first. Each write also keeps a request open, and two Chat servers a node may send 256. With break250x it is less than one server a node. The heap is 12 of 32 GB. All three are first guesses for an `r7g.xlarge` or `r8g.xlarge`; the monitor shows what waits (`cassandra_waiting`), and [stack/variables.tf](stack/variables.tf) has them as settings.
- **Valkey and not Redis**, because Presence needs `HPEXPIRE`. ElastiCache has it only in Valkey 9.
- **The Media service uses a fixed key pair**, not the role of the machine: its S3 client has no other way. The pair belongs to a login that can use one bucket, from this network, until the expiry. The names of its two buckets are fixed in the code, so here they are two folders of one bucket, see [stack/storage.tf](stack/storage.tf).
- **PostgreSQL and the logs** never show the values of a statement. Slow statements, waits for locks, slow reads and pauses of Cassandra are logged.

**Secrets.** Terraform makes them new for every run. Machines read them from the encrypted bucket, each kind only its own. They are not in the user data and in no output. Parameter Store would need a paid endpoint. Terraform's state on your computer has them too, so git ignores it.

## What was checked

None of it used an account. `./check.sh` repeats the first table.

| Checked by `check.sh` | How |
|---|---|
| Both Terraform stacks: machines and disks as in `prices.json`, tags, who reaches whom, no visible secret, refusals | `terraform test` with a stand-in for AWS |
| The switch deletes only with both tags, goes on after errors | Unit tests with stand-ins |
| `up.sh`, `arm.sh`, `export.sh`, `down.sh` refuse when they should | The real scripts with stand-ins for `aws`, `terraform` and `ssh` |
| `repair.sh` refuses everything unknown, does nothing twice, and never shows a secret. A crash of the load tool goes on with the same run | The real scripts with stand-ins for Docker and the load tool |
| The files of every machine of all six profiles | Made from Terraform's own output, then read by Compose, Envoy, Prometheus and the load tool |

There was also a rehearsal on one computer: containers with Amazon Linux played 3 app servers, 3 for Kafka and one each for Cassandra, media, a worker and the control host, and each ran its own user data.

That Terraform renews the session of a role was tried once with a local stand-in for AWS, whose sessions ended after 8 seconds.

| Checked in the rehearsal | Result |
|---|---|
| The start of all machines, and `boot.sh` a second time | All 55 parts answered, and each app server was master of one shard |
| TLS to Valkey, and to PostgreSQL that refuses anything else | Works, also for LiveKit and the monitor |
| `test.sh`, with 2 users | Every message arrived. The report, `export.json` and all files in the bucket were right, also after an early end and after an overload |
| Copies to the bucket during a test, with the real `aws` command and a local S3 server | A file that still grows arrives as its exact beginning |
| The names of all metrics that the load tool asks for | They exist |
| The login limit | 5 a second for others, no limit for a worker, and a forged address does not help |
| coturn | It relays to the network of the test machines and refuses the backend, `127.0.0.1` and `169.254.169.254` |
| Disks, also after a restart | Found by their size, formatted once |
| The expiry | Two app servers switched themselves off. The third was master of all shards 3 seconds later |

On 2026-12-29 one Cassandra node was started on a computer with the start command of [hosts/cassandra.compose.yaml](hosts/cassandra.compose.yaml) and a small heap. It had the settings above, and `chat migrate` made all 7 tables. How fast they are on an `r7g.xlarge` is not known.

| Not checked | What could happen |
|---|---|
| Anything of AWS itself: the rights of the roles, the network, times, more than one Cassandra machine | The pilot is the test for this. Keep its expiry short |
| Sound and video of group calls through these LiveKit servers | The calls of the pilot fail, and the report says so |
| That RDS lets us set all five log parameters | `up.sh` asks before it makes anything |
| `HPEXPIRE` on ElastiCache itself. It works with the image `valkey/valkey:9.1.5` | Presence fails, and `ready.sh` shows it |
| That the memory limits are enough at 29,167 connections a server | A container restarts; the agent reports it |
| How much of Valkey's traffic to its standby is billed | The table has 80 GB. An hour of a full network, 0.94 Gbit/s, would be about 420 GB or 10 USD with tax |
| Systems Manager: that the agent of the machines finds the endpoints, and that these few rights are enough for it | `test.sh` refuses to start and names the machines. To run without repairs, on `control`: `sudo sh -c 'cd /var/lib/load && jq "del(.repair)" run.json >new.json && cat new.json >run.json && rm new.json'` |
| That the first zones, `ap-south-1a` and `ap-south-1b`, have all machine types. AWS lists them for the region only | `up.sh` asks before it makes anything. Others: `-var zone=…` and `-var standby_zone=…` |
| The price for copies to the standby of ElastiCache | At most 0.02 USD a GB, which is in the table |
| How long the quota takes | Days, sometimes |
| Whether an hour is enough for all after the load: the last answers, the audit, the report and the copies | It needs about 50 minutes by calculation. What is not copied at the end is lost; the copies every 5 minutes are there |

## Files

| | |
|---|---|
| [guard/](guard) | The dead-man switch and the bucket: made first, removed last |
| [stack/](stack) | Everything else. [fleet.tf](stack/fleet.tf) has the sizes |
| [hosts/](hosts) | What runs on the machines: one compose file for each kind, [boot.sh](hosts/boot.sh), and [render.py](hosts/render.py), which makes the settings of a machine and `run.json` for the load tool |
| `*.sh` | The steps above. [managed-logs.sh](managed-logs.sh) is a part of `export.sh` |
