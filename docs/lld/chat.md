# Chat service

Checks, saves, copies and delivers messages, ticks, edits and deletes. Read [LLD sections 3 to 7](../LLD.md#3-shard-routing) first; this file adds what is needed to build it. [journal.md](journal.md) describes the mode with one heavy write for each message.

**APIs:** `ChatService`, `ReplicaService` (`proto/chat/v1/chat.proto`). No HTTP.
**Data:** Cassandra [`user_log`, `task_hints`](../contracts/storage.md#1-cassandra-keyspace-chat), and with `CHAT_SPLIT_*` the [tables of plain writes](../contracts/storage.md#13-user_entries-entry_ids-plain_tasks-finished_tasks-receipt_progress). Reads Redis `acl:*`, `conn:user:*`.
**Kafka:** sends `chat.copies`, `chat.copies.retry`, `chat.receipts`, `chat.media-links`, `notify.push`, `failed.chat`. Reads `chat.copies`, `chat.copies.retry`, `chat.receipts`, `user.events`, `group.events`.

## Packages

| Package | Content |
|---|---|
| `internal/userlog` | `State` (one user's cached log) and pure planning: request + state + time → `Batch` + answers. No IO |
| `internal/actor` | One goroutine per user, registry, eviction |
| `internal/shard` | Candidate, master, takeover, sweep, slave |
| `internal/access` | Block and membership checks: Redis, then User or Group |
| `internal/deliver` | Routes and `Push` calls |
| `internal/cassandra` | `LogStore`, `HintStore`, `PlainStore` |
| `internal/events` | Task sender, consumers |
| `internal/grpcapi` | Handlers |
| `internal/cluster` | Finding the master, forwarding to it, reports about copies and ticks |
| `internal/ackbatch` | One queue for the acks of all users, only with `CHAT_ACK_BATCH` |
| `internal/redis`, `internal/clients` | Reading Redis, calling other services |

The program has the commands `chat migrate` and `chat ring init|add|remove`; without one it runs the server.

Planning is separate from IO because it holds nearly all the rules and can be tested with tables.

```go
// userlog
type State struct { /* static columns, devices, waiting messages, tasks, id and last caches */ }

// Batch is one atomic change. The same value goes to Cassandra, to State.Apply and to the slaves.
type Batch struct {
	FromRev, ToRev   int64
	Static           Static
	Puts             []Row          // Row.OnlyIfNew marks id rows
	Deletes          []RowKey
	DeleteMsgsUpTo   int64
}
func (s *State) PlanSend(b *Batch, req Send, now time.Time) (SendOutcome, error) // ErrNeedID, ErrNeedLast: load, then plan again
func (s *State) PlanAppend(b *Batch, e Entry, now time.Time) AppendOutcome
func (s *State) PlanAck(b *Batch, d DeviceID, seq int64)
func (s *State) PlanRead(b *Batch, r Read)
func (s *State) Apply(b Batch)

// actor declares what it needs
type LogStore interface {
	Claim(ctx context.Context, u UserID, epoch int64, o ClaimOptions) (Claimed, error) // ErrNewerMaster
	Load(ctx context.Context, u UserID, after int64) (Loaded, error)        // devices, messages, tasks
	IDRow(ctx context.Context, u UserID, id MessageID) (IDRow, bool, error)
	LastRow(ctx context.Context, u UserID, k ChainKey) (LastRow, bool, error)
	Messages(ctx context.Context, u UserID, after int64, limit int) ([]Entry, error)
	Write(ctx context.Context, u UserID, epoch int64, b Batch) error        // ErrConflict, ErrUnknown
}
```

## The actor

State: `inbox chan request` (256), `State`, `claimedEpoch`, routes with `sent_seq`, one timer for the next flush, push deadline or retry.

Loop:

1. Wait for a request, the timer, or stop.
2. Collect what waits: up to 32 requests or 64 KB.
3. If there is no state: claim, then load. If the claim finds a newer master, answer `UNAVAILABLE` and stop. With `CHAT_SPLIT_READ`, the tables of plain writes are read after the claim too, at the same time as the log, or beside a copy from the time as slave.
4. Plan each request in order into one `Batch`. If a plan needs an `id` or `last` row that is not cached, read it, then plan again. Acks and finished tasks are added to any batch; alone, they wait at most 200 ms.
   - With `CHAT_SPLIT_*`, ticks and finished tasks alone need no batch: a helper goroutine saves them with a plain write, one at a time, and the loop goes on. After ticks it asks ZooKeeper whether this server still is the master, and only then the caller gets its answer. See [storage 1.3](../contracts/storage.md#13-user_entries-entry_ids-plain_tasks-finished_tasks-receipt_progress).
   - With `CHAT_JOURNAL`, only what this user sends, changes of his devices, profile and blocks, and deleted chats go into a batch. Copies, ticks and reads wait in a queue of 256 for the next plain write; acks (after 200 ms), finished tasks and deletes (after at most 30 s) go along. After a write with entries or tasks a helper asks ZooKeeper, at most 1 s, and only then the callers get their answers and devices the entries. A batch that comes meanwhile takes the waiting jobs along with new numbers. See [storage 1.4](../contracts/storage.md#14-what-chat_journal-adds).
   - With `CHAT_FIX_CONFIRM_SKIPS`, an answer that saves nothing because something is not there also waits for ZooKeeper: nothing else tells an old master that it is wrong about that.
5. If the batch adds the first task, write the hint first.
6. `Write`. Then by result:

| Result | Do |
|---|---|
| Applied | `Apply`, send to slaves, answer, deliver, send tasks |
| `ErrConflict`: a new id already exists | Read the `id` rows of **all** new ids in this batch, because Cassandra names only one of them. Then plan again, once |
| `ErrConflict`: other epoch or `rev` | Drop the state, load again, plan again, once. A higher epoch: stop |
| `ErrUnknown` (timeout) | Answer `UNAVAILABLE`, drop the state |

If ZooKeeper does not confirm this server as master, the answer is `UNAVAILABLE` too, the state is dropped, and the actor loads it again after a short wait. The claim then shows whether there is a newer master.

7. Start sending what changed. `Push` calls and Kafka sends run in one helper goroutine for each actor while there is work. Results come back through the inbox's internal lane, which has its own space (32) and is read first, so a full inbox cannot block them.

An actor stops after 5 idle minutes if it has no unfinished tasks: it deletes its hint and leaves the registry. With `CHAT_SPLIT_TASKS` it first deletes the rows of finished tasks. While it runs, they stay for at most 5 minutes. When memory is needed, idle actors with tasks can be stopped too; then the hint stays, and the sweep starts them again. With `CHAT_JOURNAL`, an actor with open copies or ticks always stays, and one with a connected device that has not confirmed everything stays until memory is needed; one without tasks first saves and deletes what would have waited, so that its hint can go.

**Registry:** `map[UserID]*actor` under one mutex. An actor that wants to stop asks the registry, which removes it only if its inbox is empty. So a user never has two actors in one server.

## Flows

Sending is described in [LLD 4.3 and 4.4](../LLD.md#43-saving-a-direct-message-a-to-b).

**What each request writes**

| Request | id | last | msg | tasks | other |
|---|---|---|---|---|---|
| Send, direct | yes | yes | yes | copy, push, media link | |
| Send, direct, hidden | yes, `hidden` | yes, `hidden` | | copy | |
| Send, group | yes | yes | yes, own log | copy, media link | |
| Append `message` from someone else | yes | | yes | push | |
| Append `message`, own copy | yes | | yes | | Nothing is saved if the user has no device other than the one that sent it |
| Append `receipts` | | | yes; with `CHAT_SPLIT_RECEIPTS` a row in `user_entries` instead, and no batch | | |
| Append other entries | yes | | yes | push for `missed_call` | |
| Ack | | | | ticks | cursor, deletes |
| Read | | | `read_sync`, if there is another device | ticks, push `dismiss` if there is a phone other than the reader | |
| Delete chat | yes (`op_id`) | | `chat_deleted`, if there is another device | | |
| Register device | | | | | `dev` row; old phone's cursor |

With `CHAT_JOURNAL`, the rows of an Append and of Read are in the [tables of plain writes](../contracts/storage.md#14-what-chat_journal-adds), and the double ticks of an ack are no row at all: they are made in memory.

- **Push task:** only for `text`, `media`, `gif` and `delete`. Edits and reactions make none.
- **Media link:** `ADD` for a new media message, from the log where it is saved first. `REMOVE` for a delete for everyone, with the target's id. Copies make none.
- **Push for a delete:** `retract`, instead of a message push. A message push task still waiting for the target is dropped.
- **`prev_id` for the receiver:** direct: emptied when the `last` row is `hidden`. Copies: kept only if the previous message has an `id` row in this log that is not hidden.
- **`own`:** when an entry goes to the device that sent it, the content is left out.

**Device removed** (`user.events`): set the row to REMOVED with a TTL of 60 days, close its connection, compute the lowest cursor again and delete what nobody waits for. `Attach` for it answers `PERMISSION_DENIED`. A phone in LOGGED_OUT still counts for deletion. `RegisterDevice` never brings a REMOVED device back: `FAILED_PRECONDITION`.

**Group events** (`group.events`): read the member list; if Redis has a lower version than the event, call `LoadGroupAcl` first. Append the event to the log of each member, and of each person in `members_removed`. `deleted` is not sent to anyone.

**Account deleted:** claim, then one batch sets `deleted` and removes the rows of every kind. It waits until Kafka has the user's copy, ticks and media-link tasks, because their messages were already confirmed to others. The static row stays, so later copies are answered `DONE` and thrown away.

**Daily check:** when an actor loads and `devices_checked_at_ms` is older than 24 hours, it compares its devices with `UserService.ListDevices` in the background. It notes its own devices first and asks User second. A noted device that User does not list is removed; an active device that has no row is registered. The order matters: User saves a device before it registers it here, so a device that is being added is never removed by mistake.

**Ring change:** a master gets a new number, drops the actors of slots it lost, and reads the hints of slots it gained. With `CHAT_SPLIT_RECEIPTS` or `CHAT_FIX_CONFIRM_SKIPS`, an actor that is not dropped yet claims no user of another shard with the new number. With `CHAT_JOURNAL`, each actor that stays loads its user again before its next write.

**Forwarding:** the handler looks up the master. If it is another server, it calls it with `x-chat-hops` + 1. `Append` with users of several shards is split first. A consumer of `user.events` can run on any server too, so it passes the event to the master with a private call between Chat servers, `chat.internal.PeerService/ApplyUserEvent` (`internal/cluster`).

**Late `Attach` or `Detach`:** when a device moves quickly between Connection servers, the calls of its old connection can come after those of the new one. Connection writes `conn:user:{id}` before it calls `Attach`, so after every `Attach`, and after a connection has ended, the actor reads this key and uses the connection named there.

## Goroutines

| Goroutine | Started by | Ends when |
|---|---|---|
| ZooKeeper session and one candidate per shard | `main` (errgroup) | shutdown |
| Shard as master: sweep, hint reader | candidate | mastership is lost or given away |
| Shard as slave: `Follow` stream | candidate | it becomes master, or shutdown |
| Actor, and its helpers | registry | idle, evicted, mastership lost |
| Consumers: one poller each, `CHAT_EVENT_LANES` lanes | `main` | shutdown, after the lanes are empty |

A mastership has its own `context`. Losing it, or giving it to a server with fewer shards, cancels the context, and the shard waits for all its actors before it can become a candidate again.

## Failures

| What | Effect |
|---|---|
| Cassandra slow or down | `UNAVAILABLE`; the phones keep the messages |
| Redis down | Checks fail closed: `UNAVAILABLE`. Delivery goes on with known routes |
| User or Group down | Only matters when Redis has no entry |
| Kafka down | Tasks wait. After 1,000 for one user: `busy`. With `CHAT_JOURNAL` only notifications and media links wait: the master gives copies and ticks to the other logs itself. New messages and reads of a user get `busy` when 10,000 of his saved tasks for copies and ticks are open, or 4 MiB of them |
| Connection server down | Routes are forgotten; the push task covers the phone |
| ZooKeeper lost | The gate closes; everything answers `UNAVAILABLE`. With `CHAT_JOURNAL`, copies, ticks and reads wait already before that, as soon as ZooKeeper does not answer |
| One server has the shards of others after a crash | They [even out](../LLD.md#3-shard-routing), one shard every 30 seconds |

## Configuration

| Variable | Default |
|---|---|
| `CHAT_SHARDS` | `s0,s1`: shards this server is a candidate for |
| `CHAT_CASSANDRA_CALLS` | `128` calls to Cassandra at the same time. Others wait; the wait counts against their time limit |
| `CHAT_FANOUT_CALLS` | `16` calls to Chat servers at the same time, for each topic, to put copies, ticks and group changes into the logs of others |
| `CHAT_EVENT_LANES` | `64` records of one topic that are handled at the same time. At most 16 times as many are read ahead |
| `CHAT_ACTOR_INBOX`, `CHAT_ACTOR_IDLE` | `256`, `5m` |
| `CHAT_CACHE_BYTES` | `134217728` |
| `CHAT_FLUSH_DELAY` | `200ms` |
| `CHAT_PUSH_WAIT` | `5s` |
| `CHAT_MAX_TASKS_PER_USER` | `1000` |
| `CHAT_SWEEP_EVERY` | `60s` |
| `CHAT_BALANCE_AFTER` | `30s` without a change of any master, before this server asks for a shard of a server with at least 2 more. `0`: it never asks |
| `ZK_SESSION_TIMEOUT` | `10s` |
| `CHAT_SPLIT_READ` | `false`: read and clean up the [tables of plain writes](../contracts/storage.md#13-user_entries-entry_ids-plain_tasks-finished_tasks-receipt_progress). The next three need it. Set them before the first message and do not change them |
| `CHAT_SPLIT_RECEIPTS` | `false`: save ticks with plain writes |
| `CHAT_SPLIT_TASKS` | `false`: note finished tasks with plain writes |
| `CHAT_SPLIT_PROGRESS` | `false`: save with plain writes which ticks a device has confirmed |
| `CHAT_JOURNAL` | `false`: save everything but what a user sends with plain writes. It turns on the four above and `CHAT_FIX_TICK_IDS`, `_LINKED_WEBSITE`, `_CONFIRM_SKIPS` and `_COPY_ORDER`; the start refuses it if one of them is set to `false`. `CHAT_FIX_BLOCKED_TICKS` and `CHAT_FIX_EXPIRED_TICKS` are on too if they are not set. `CHAT_FANOUT_CALLS` is then `256` if it is not set. Set it before the first message and do not change it |
| `CHAT_GROUP_LOG` | `off`: each member has a copy of a group message. `shadow`: also one [log for each group](journal.md#one-log-for-each-group), which nobody reads. `full`: only that log. Only with `CHAT_JOURNAL`. An experiment. Never go from `full` back to another value with data in use: the members have no copies |
| `CHAT_KEEP_HISTORY` | `false`: a message is deleted when all devices have it, as the HLD says. `true`: it stays for its 30 days, and [a new phone gets it](journal.md#history-on-the-server). Only with `CHAT_JOURNAL`. An experiment |
| `CHAT_ACK_BATCH` | `false`: one queue for all users of the server says when acks are saved, instead of a timer for each user. Only with `CHAT_JOURNAL` |
| `CHAT_ACK_BATCH_COUNT`, `_DELAY` | `512`, `200ms`: acks are saved when so many wait, or so long after the first of them |
| `CHAT_ACK_BATCH_BYTES` | `67108864`: memory for waiting acks. From 70% they are saved at once, from 90% new messages get `busy`, and at 100% new acks are left out: the device sends them again |
| `CHAT_ACK_BATCH_WRITES` | `64` users whose acks are saved at the same time. Less than `CHAT_CASSANDRA_CALLS` |

These repair wrong ticks. All are `false`, are read at the start, and can be turned off at any time. With `CHAT_JOURNAL` the first four must stay on.

| Variable | With it | Needs before |
|---|---|---|
| `CHAT_FIX_TICK_IDS` | An entry with the ticks of several records gets an id [made of all of them](../contracts/events.md#consumer-rules) | |
| `CHAT_FIX_LINKED_WEBSITE` | A new website starts at what some device and also the phone have confirmed, not at the end of the log | |
| `CHAT_FIX_CONFIRM_SKIPS` | An answer that saves nothing waits until ZooKeeper has confirmed this server as master | |
| `CHAT_FIX_COPY_ORDER` | A member's log takes a group message only [after the one](../contracts/events.md#consumer-rules) that its sender had sent before | The new version on all Chat servers |
| `CHAT_FIX_BLOCKED_TICKS` | A tick names the messages that its reader never gets because he had blocked the sender | The new version of Connection, then on all Chat servers |
| `CHAT_FIX_EXPIRED_TICKS` | A tick also names the times of messages that have expired before any device had them | The same |

## Metrics

`chat_send_total{result}`, `chat_send_seconds`, `chat_delivery_seconds` (saved to queued on a connection), `chat_batch_requests`, `chat_batch_result_total{result}`, `chat_plain_write_total{result}` (only with `CHAT_SPLIT_*`: `saved`, `unknown`, `not_confirmed`), `chat_actors`, `chat_cache_bytes`, `chat_cache_total{result}`, `chat_tasks_waiting`, `chat_oldest_task_seconds`, `chat_master{shard}`, `chat_epoch{shard}`, `chat_takeover_seconds`, `chat_fenced_total`, `chat_cassandra_calls`, `chat_cassandra_calls_limit`, `chat_cassandra_wait_seconds{result}`, `chat_fanout_wait_seconds{topic}`. Only with `CHAT_JOURNAL`: `chat_settle_seconds` (from a copy or tick to the moment when every log has it), `chat_direct_tasks_total{reason}` (copies and ticks that the master gives to the logs without Kafka), `chat_settle_reports_total{result}`. With `CHAT_ACK_BATCH` also `chat_ack_*`: the acks that wait, their memory, and what became of them.

**Is Cassandra slow, or is our own limit too low?** `dependency_duration_seconds{dependency="cassandra"}` has the time of the calls without their wait, and `chat_cassandra_wait_seconds` has only the wait. `chat_fanout_wait_seconds` says the same about `CHAT_FANOUT_CALLS`.

| Wait | Time of the calls | Reason |
|---|---|---|
| grows | as usual | `CHAT_CASSANDRA_CALLS` is too low |
| grows | grows | Cassandra is slow, so calls queue up here too. More calls at once would make it slower |
| about 0 | grows | Cassandra is slow, although this server has few calls running |

`result="gave_up"` counts calls that never started. They are not in `dependency_duration_seconds`.

## Tests

- **Planning, with tables:** first message, next, repeated, wrong previous, hidden, unblocked after hidden, edit at 15:00 and 15:00.001, delete at 3 hours, admin delete, retry of an old accepted edit, cursor at, below and above `log_seq`, inherited cursor, three devices with different cursors.
- **Property:** after random requests, `Apply(batch)` gives the same state as loading from the store.
- **Actor with a fake store that fails before or after a write:** every answer `SAVED` is in the store, once.
- **Two masters on one store:** the lower epoch gets `ErrConflict` after a claim; before a claim its write is found by the new one.
- **Plain writes and a new master:** taking the number, the load, the write and the question to ZooKeeper in every order. The old master accepts the ticks only if the new one finds them.
- **Whole logs and whole clusters in memory:** `internal/onelog` (one user, a failure at every call) and `internal/simulation` (three servers, with lost, late and half-done writes) compare what people got with what was confirmed. `internal/golden` fails if anything changes while all switches are off.
- **Real servers:** `internal/integration` runs three Chat servers with Cassandra, Kafka, Redis and ZooKeeper in containers, and kills, pauses and stops them.
- **Real Cassandra:** claim, batch, conflict, range delete, TTL. **Real ZooKeeper:** takeover, ring change, session loss, evening out, a handover that breaks off at each step.

## Build steps

1. `shardroute`: slots, ring, watcher, with ring tests (100 to 101 shards moves about 1%).
2. `userlog` planning for direct messages, with tables.
3. Cassandra store and the shared store tests.
4. Actor and registry with the fake store.
5. `Send`, `Attach`, `AckLog` on one server without ZooKeeper: two clients can talk.
6. Candidate, claim, takeover, sweep, forwarding.
7. Tasks to Kafka, copy and ticks consumers, push tasks.
8. Slaves and `Follow`.
9. Group messages, edits, deletes, reactions, reads.
10. Consumers for `user.events` and `group.events`, account deletion, daily check.
