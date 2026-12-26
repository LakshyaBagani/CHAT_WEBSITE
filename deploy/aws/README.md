# A load test on AWS

This makes the whole backend on AWS in Sydney (`ap-southeast-2`), with machines that play the users, for a few hours. Then it deletes all of it. It is not a production setup.

> Nothing here has run on AWS yet. [What was checked](#what-was-checked) and what was not is at the end.

| Machines | pilot | core | climb | break250 |
|---|---|---|---|---|
| Users | 10,000 | 100,000 | 150,000 | 250,000, then up to 350,000 or until something fails |
| App servers (`c7g.xlarge`): the gateway and all 8 services | 6 | 6 | 6 | 12 |
| Chat shards | 6 | 6 | 6 | 12 |
| Cassandra (`r7g.xlarge`) | 3 | 3 | 3 | 6 |
| Kafka and ZooKeeper (`m7g.xlarge`) | 3 | 3 | 3 | 3 |
| LiveKit and coturn (`c7g.large`) | 2 | 2 | 2 | 2 |
| Workers that write (`c7g.xlarge`) | 2 | 6 | 9 | 18 |
| Workers that call | 1 × `c7g.xlarge` | 3 × `c7g.2xlarge` | 3 × `c7g.2xlarge` | 4 × `c7g.2xlarge` |
| Control host (`m7g.xlarge`): also Prometheus and Grafana | 1 | 1 | 1 | 1 |
| **All machines** | **18** | **24** | **27** | **46** |
| **vCPUs** | **68** | **104** | **116** | **196** |

Each profile also has PostgreSQL 18.7 on RDS (`db.r7g.large`) and Valkey 9.1 on ElastiCache (`cache.r7g.large`), both with a standby in a second zone. Everything else is in one zone. Each size can be changed: `up.sh … -var app_servers=8`, see [stack/variables.tf](stack/variables.tf).

## What it costs

`./cost.sh` prints this, and `./cost.sh pilot` every line of it:

```
           an hour  planned hours  in all  of it logs  for 6 hours
pilot         5.58            2.5   18.75        0.46        38.52
core          7.61            4.5   42.54        1.06        54.20
climb         8.29           4.75   48.83        1.10        59.07
break250     13.18            4.5   74.79        2.03        94.81

USD with 18% tax, prices of 2026-12-26. The sums have 0.5 hours more, in which everything is deleted.
```

- **The budget is 50 USD** unless `LOAD_TEST_BUDGET_USD` says something else. `up.sh` refuses when the forecast is 90% of it or more. The forecast is what all earlier runs have cost, also those that stopped halfway, and what this one costs until half an hour after its expiry.
- **The pilot fits into it. The pilot and a full run together do not**: they need a higher total.
- `.run/runs` on your computer is the list of runs from which `up.sh` counts. Keep it.
- **break250 needs an approved total of its own.** `up.sh` refuses it until somebody sets one: `LOAD_TEST_BUDGET_USD=<total> ./up.sh …`.
- The sums come from [prices.json](prices.json), not from AWS. The real bill comes a day later: look at it before the second run. `up.sh` refuses prices that nobody has checked for 30 days.
- 100 GB a month to the internet are free, if the account has not used them. The table does not count on that.

## Before the first run

1. **The account** must be on the paid plan. A new one starts on the free plan, which has only [small machines](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html). Credits that are left [are used for later bills](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier-plans.html).
2. **The quota.** A new account may run only 5 vCPUs. Ask for more some days ahead: 128 are enough for all but break250, which needs 196. `up.sh` checks this first.

   ```sh
   aws service-quotas request-service-quota-increase --region ap-southeast-2 \
     --service-code ec2 --quota-code L-1216C47A --desired-value 128
   ```
3. **The computer.** Terraform 1.11 or later, the `aws` command (version 2), `jq`, Docker, Go and `ssh`. A Mac with Apple chip builds the images for ARM directly; others need emulation, which is slow.
4. **The settings.** Copy `settings.example.env` to `settings.env` and fill it in. See [the rights](#the-rights) for the profile in it.
5. **The code.** The services must know `REDIS_TLS`, `LOG_SLOW_MS`, `CHAT_BALANCE_AFTER` and `CHAT_FANOUT_CALLS`, and the load tool must be in `test/load`. `images.sh` refuses otherwise.
6. Run `./check.sh`. It takes a few minutes and needs no account.

### The rights

In somebody else's account, or in one with other things in it, the profile should not have the rights of an administrator. This is all it needs, only in `ap-southeast-2`:

- **Make, change and delete what belongs to the test.** Everything has the tag `project=chat-load-test`. Buckets, databases, caches, functions, log groups, roles and the one login have names that begin with `chat-load-test`.
- **See lists** of machines, disks, networks, databases and caches. AWS cannot limit those to a tag. No script lists the roles, logins or buckets of the account.
- **Make roles only with a limit.** Put the name of a policy into `PERMISSIONS_BOUNDARY` in `settings.env`; then every role and the login get it as their permissions boundary. The policy must allow what [guard/main.tf](guard/main.tf), [stack/iam.tf](stack/iam.tf) and [stack/storage.tf](stack/storage.tf) give them. If it is empty, they have no such limit.

A profile may switch to a role with `role_arn` and `source_profile`. The session of a role ends after an hour, but Terraform and the `aws` command get a new one by themselves, also in the middle of a long `up.sh` or `down.sh`. This does **not** work with a session that was copied into variables like `AWS_SESSION_TOKEN`.

## A run

All commands are for this folder.

**1. Images.** Only once for each version of the code. The first command also makes the bucket for them.

```sh
./arm.sh --hours 6
./images.sh             # uploads about 2 GB
```

**2. The dead-man switch.** The clock starts here, and the time cannot be moved later.

```sh
./arm.sh --hours 2.5
```

| | pilot | core | climb | break250 |
|---|---|---|---|---|
| The plan of the load tool | 0:55 | 2:25 | 3:00 | about 2:15 |
| Before it: making everything, and the accounts | 0:30 | 0:40 | 0:45 | 1:05 |
| After it: last messages, report, export | 0:20 | 0:20 | 0:20 | 0:20 |
| **Hours for `arm.sh`** | **2.5** | **4.5** | **4.75** | **4.5** |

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

For the graphs, open http://localhost:3000 after `ssh -F .run/ssh_config -L 3000:127.0.0.1:3000 control`. The user is `admin`, and `sudo grep GRAFANA /opt/load-test/secrets/secrets.env` shows the password.

**6. Save everything.** This copies the logs, metrics and evidence into `evidence/<run>`, also the logs of RDS. It says what is missing, if something is.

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
2. **The dead-man switch** ([guard/](guard)) is a small function in AWS. From the expiry on it starts every 5 minutes and deletes the machines, databases, caches, disks and addresses that have both tags: `project=chat-load-test` and the exact `run_id`. Its rights allow nothing else. It does not wait for an export.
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
| Your address has changed | Correct `settings.env` and repeat `up.sh` |
| The test shall end now | On `control`: `sudo pkill -f '^/usr/local/bin/load run'`, with the `^`. It ends in order, which takes some minutes, and `test.sh` still writes the report |
| What happened at the peak | On `control`: `as_load logs -in monitor -run runs/<run> -stage peak -level warn` |
| `load run` has crashed | On `control`: `as_load audit -fetch run.json` gets the evidence from the workers. Then `as_load report -monitor monitor -close .` |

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
- **No NAT gateway.** The machines reach S3 through a free endpoint and nothing else outside. That is enough for Docker, because the packages of Amazon Linux 2023 are in S3. The images come from the bucket.
- **Containers use the network of the machine.** This saves the address translation for up to 30,000 connections a server. Each service therefore has ports of its own: 80nn for HTTP, 90nn for gRPC and 91nn for metrics, see [hosts/app.compose.yaml](hosts/app.compose.yaml).

**The app servers**

- **All 8 services run on every server**, also those that need only 2 copies. So all servers are equal, each service finds the others on its own machine, and one graph of one server shows them all. The memory limits add up to 7.1 of 7.6 GB.
- **Each shard has 3 candidates.** The servers are in groups of 3 or 4, and all in a group stand for the same shards. So the masters [even out by themselves](../../docs/LLD.md#3-shard-routing), one shard every 30 seconds, until no server has two. `ready.sh` waits for that.
- **Chat gives copies to others with 128 calls at a time and in 256 lanes**, and not 16 and 64 as on one computer. A call to another machine takes longer. Both are first guesses: `chat_fanout_wait_seconds` shows whether they are too low.
- **The login limit** of the gateway is 5 a second for each address. A worker has thousands of users at one address, so workers get 1,000. `render.py` adds this to the local [envoy.yaml](../envoy/envoy.yaml); everybody else keeps the 5. Its limit of 50,000 connections is enough for 25,000 a server.

**The workers**

- **2 that write are enough for the pilot.** In a container with 4 processors on a Mac, 5,000 users with 2,500 messages a second took 0.6 of them, and 16,700 users with 1,667, as in the burst of `core`, took 0.5. Those of AWS are slower, but even at a third of the speed a worker is below 50%. From 70% on, a run would be invalid.

**The databases**

- **Cassandra's commit log has a small disk of its own.** A write waits for it, and must not wait for compactions. No extra IOPS are bought: an `r7g.xlarge` cannot use more than two disks have for free.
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
| The files of every machine of all four profiles | Made from Terraform's own output, then read by Compose, Envoy, Prometheus and the load tool |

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

| Not checked | What could happen |
|---|---|
| Anything of AWS itself: the rights of the roles, the network, times, more than one Cassandra machine | The pilot is the test for this. Keep its expiry short |
| Sound and video of group calls through these LiveKit servers | The calls of the pilot fail, and the report says so |
| That RDS lets us set all five log parameters | `up.sh` asks before it makes anything |
| `HPEXPIRE` on ElastiCache itself. It works with the image `valkey/valkey:9.1.5` | Presence fails, and `ready.sh` shows it |
| That the memory limits are enough at 25,000 connections a server | A container restarts; the agent reports it |
| The price for copies to the standby of ElastiCache | At most 0.02 USD a GB, which is in the table |
| How long the quota takes | Days, sometimes |

## Files

| | |
|---|---|
| [guard/](guard) | The dead-man switch and the bucket: made first, removed last |
| [stack/](stack) | Everything else. [fleet.tf](stack/fleet.tf) has the sizes |
| [hosts/](hosts) | What runs on the machines: one compose file for each kind, [boot.sh](hosts/boot.sh), and [render.py](hosts/render.py), which makes the settings of a machine and `run.json` for the load tool |
| `*.sh` | The steps above. [managed-logs.sh](managed-logs.sh) is a part of `export.sh` |
