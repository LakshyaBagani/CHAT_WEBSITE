# Chat service

Checks, saves, copies and delivers messages, ticks, edits and deletes. Read [LLD sections 3 to 7](../LLD.md#3-shard-routing) first; this file adds what is needed to build it. [journal.md](journal.md) explains how Chat saves.

**APIs:** `ChatService`, `ReplicaService` (`proto/chat/v1/chat.proto`). No HTTP.
**Data:** BookKeeper, [one range for each shard](../contracts/storage.md#1-bookkeeper-the-logs-of-chat). Reads Redis `acl:*`, `conn:user:*`.
**Kafka:** sends `chat.copies`, `chat.copies.retry`, `chat.receipts`, `chat.media-links`, `notify.push`, `failed.chat`. Reads `chat.copies`, `chat.copies.retry`, `chat.receipts`, `user.events`, `group.events`.

## Packages

| Package | Content |
|---|---|
| `internal/userlog` | `State` (one user's cached log) and pure planning: request + state + time → `Batch` + answers. No IO |
| `internal/actor` | One goroutine per user, registry, eviction |
| `internal/shard` | Candidate, master, takeover, sweep, slave |
| `internal/access` | Block and membership checks: Redis, then User or Group |
| `internal/deliver` | Routes and `Push` calls |
| `internal/bkstore` | `LogStore`, `HintStore`, `PlainStore` on ledgers of BookKeeper: one `Range` for each shard, with its state, checkpoints, and the index on the local disk |
| `bridge/` (Java) | The official client of BookKeeper behind a small gRPC service |
| `internal/events` | Task sender, consumers |
| `internal/grpcapi` | Handlers |
| `internal/cluster` | Finding the master, forwarding to it, reports about copies and ticks |
| `internal/ackbatch` | One queue for the acks of all users, only with `CHAT_ACK_BATCH` |
| `internal/redis`, `internal/clients` | Reading Redis, calling other services |

The program has the command `chat ring init <shards>`; without one it runs the server. Shards cannot be added or removed later: [why](../contracts/storage.md#17-names-in-zookeeper).

Planning is separate from IO because it holds nearly all the rules and can be tested with tables.

```go
// userlog
type State struct { /* numbers, devices, waiting messages, tasks, id and last caches */ }

// Batch is one atomic change. The same value goes to the range, to State.Apply and to the slaves.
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
3. If there is no state: claim, then load. If the claim finds a newer master, answer `UNAVAILABLE` and stop. What plain changes have saved is read after the claim too, also beside a copy from the time as slave.
4. Plan each request in order into one `Batch`. If a plan needs an `id` or `last` row that is not cached, read it, then plan again. Acks and finished tasks are added to any batch; alone, they wait at most 200 ms.
   - Only what this user sends, changes of his devices, profile and blocks, and deleted chats go into a batch. Copies, ticks and reads wait in a queue of 256 for the next plain change; acks (after 200 ms), finished tasks and deletes (after at most 30 s) go along. Only when BookKeeper has the change, which also shows that this server is still the master, the callers get their answers and devices the entries. A batch that comes meanwhile takes the waiting jobs along with new numbers. See [journal.md](journal.md).
   - An answer that saves nothing because something is not there also waits for such a write, if need be an empty one: nothing else tells an old master that it is wrong about that.
5. If the batch adds the first task, write the hint first.
6. `Write`. Then by result:

| Result | Do |
|---|---|
| Applied | `Apply`, send to slaves, answer, deliver, send tasks |
| `ErrConflict`: a new id already exists | Read the `id` rows of **all** new ids in this batch, because the answer names only one of them. Then plan again, once |
| `ErrConflict`: other epoch or `rev` | Drop the state, load again, plan again, once. A higher epoch: stop |
| `ErrUnknown` (timeout) | Answer `UNAVAILABLE`, drop the state |

If BookKeeper refuses the write of a plain change, or does not answer, the answer is `UNAVAILABLE` too, the state is dropped, and the actor loads it again after a short wait. The claim then shows whether there is a newer master.

7. Start sending what changed. `Push` calls and Kafka sends run in one helper goroutine for each actor while there is work. Results come back through the inbox's internal lane, which has its own space (32) and is read first, so a full inbox cannot block them.

An actor stops after 5 idle minutes if it has no unfinished tasks: it deletes its hint and leaves the registry. When memory is needed, idle actors with tasks can be stopped too; then the hint stays, and the sweep starts them again. An actor with open copies or ticks always stays, and one with a connected device that has not confirmed everything stays until memory is needed; one without tasks first saves and deletes what would have waited, so that its hint can go.

**Remembered ids** (`userlog/ids.go`): a `State` knows its last 1,000 message ids with their rows, and also ids that certainly do not exist. So a repeat is found without a read. They are one block without pointers, 96 bytes for each and 2 for the table that finds them, which grows by half until it has room for 1,000. The hash only says where to look; all 16 bytes of the id are compared. An id whose text would not come back exactly from 16 bytes, or a row with such an id, stays as a whole beside the block. Only the owner of the `State` uses the block, and everybody else gets copies. What is stored and sent to slaves does not depend on it.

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
| Append `receipts` | | | yes | | |
| Append other entries | yes | | yes | push for `missed_call` | |
| Ack | | | | ticks | cursor, deletes |
| Read | | | `read_sync`, if there is another device | ticks, push `dismiss` if there is a phone other than the reader | |
| Delete chat | yes (`op_id`) | | `chat_deleted`, if there is another device | | |
| Register device | | | | | `dev` row; old phone's cursor |

An Append and a Read are plain changes, everything else is a batch. The double ticks of an ack are no row at all: they are made in memory.

- **Push task:** only for `text`, `media`, `gif` and `delete`. Edits and reactions make none.
- **Media link:** `ADD` for a new media message, from the log where it is saved first. `REMOVE` for a delete for everyone, with the target's id. Copies make none.
- **Push for a delete:** `retract`, instead of a message push. A message push task still waiting for the target is dropped.
- **`prev_id` for the receiver:** direct: emptied when the `last` row is `hidden`. Copies: kept only if the previous message has an `id` row in this log that is not hidden.
- **`own`:** when an entry goes to the device that sent it, the content is left out.

**Device removed** (`user.events`): set the row to REMOVED with a TTL of 60 days, close its connection, compute the lowest cursor again and delete what nobody waits for. `Attach` for it answers `PERMISSION_DENIED`. A phone in LOGGED_OUT still counts for deletion. `RegisterDevice` never brings a REMOVED device back: `FAILED_PRECONDITION`.

**Group events** (`group.events`): read the member list; if Redis has a lower version than the event, call `LoadGroupAcl` first. Append the event to the log of each member, and of each person in `members_removed`. `deleted` is not sent to anyone.

**Account deleted:** claim, then one batch sets `deleted` and removes the rows of every kind. It waits until Kafka has the user's copy, ticks and media-link tasks, because their messages were already confirmed to others. The static row stays, so later copies are answered `DONE` and thrown away.

**Daily check:** when an actor loads and `devices_checked_at_ms` is older than 24 hours, it compares its devices with `UserService.ListDevices` in the background. It notes its own devices first and asks User second. A noted device that User does not list is removed; an active device that has no row is registered. The order matters: User saves a device before it registers it here, so a device that is being added is never removed by mistake.

**Ring change:** a master gets a new number, drops the actors of slots it lost, and reads the hints of slots it gained. An actor that is not dropped yet claims no user of another shard with the new number, and each actor that stays loads its user again before its next write. The list of shards itself cannot change; a server whose ring is not that of its data stops.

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
| BookKeeper or the bridge slow or down | `UNAVAILABLE`; the phones keep the messages. There is no other store, and nobody hears "sent". Chat opens the range again by itself |
| One bookie down | Nothing, as long as 3 are left. With only 2 of 4 nobody can write |
| Redis down | Checks fail closed: `UNAVAILABLE`. Delivery goes on with known routes. Chat asks again every 0.5 seconds, so messages go on within a second after Redis answers |
| User or Group down | Only matters when Redis has no entry |
| Kafka down | Tasks wait. Only notifications and media links wait; after 1,000 for one user: `busy`. the master gives copies and ticks to the other logs itself. New messages and reads of a user get `busy` when 10,000 of his saved tasks for copies and ticks are open, or 4 MiB of them |
| Connection server down | Routes are forgotten; the push task covers the phone |
| ZooKeeper lost | The gate closes; everything answers `UNAVAILABLE`. Until the server notices it, everything goes on: the writes in BookKeeper show that it is still the master |
| One server has the shards of others after a crash | They [even out](../LLD.md#3-shard-routing), one shard every 30 seconds |

## Configuration

| Variable | Default |
|---|---|
| `CHAT_SHARDS` | `s0,s1`: shards this server is a candidate for |
| `BK_BRIDGE`, `BK_NAMESPACE` | none: the address of the bridge, and the first part of all names of the data |
| `BK_INDEX_DIR`, `BK_INDEX_CACHE_BYTES` | empty: the rows stay in memory. A folder: they are on this disk, with a cache of `67108864` bytes for all shards. It cannot be changed for data that is there |
| `BK_INDEX_TABLE_BYTES` | `33554432`: the newest rows, in memory. Up to 4 such tables wait for the disk. Smaller ones are written more often |
| `BK_IN_FLIGHT` | `32` entries of a shard without an answer. Fewer make bigger entries |
| `BK_CACHE_BYTES` | `67108864`: texts of a shard in memory |
| `BK_ROTATE_BYTES`, `BK_ROTATE_EVERY` | `268435456`, `1h`: a ledger ends |
| `BK_CHECKPOINT_BYTES`, `_EVERY`, `_RATIO` | `268435456`, `6h`, `0`: a checkpoint is made; with a ratio it also waits until so many times its last size is written |
| `BK_COPY_RATE` | `0`, no limit: bytes a second at which a checkpoint is written |
| `BK_COPY_FOLLOW` | `0`: always at `BK_COPY_RATE`. `1.25`: 1.25 times as fast as the log grows meanwhile, but at most at that rate, and at least 1 MB a second. So the checkpoints of several shards are an even load for the disks, see [storage](../contracts/storage.md#15-checkpoints-and-deletes) |
| `BK_CHECK_RATE` | `16000000`, `0` is no limit: bytes a second at which a checkpoint is read again before it is used |
| `BK_SINGLE_CHANGES` | `false`; `true` puts each change into an entry of its own, only for comparisons |
| `CHAT_FANOUT_CALLS` | `256` calls to Chat servers at the same time, for each topic, to put copies, ticks and group changes into the logs of others |
| `CHAT_EVENT_LANES` | `64` records of one topic that are handled at the same time. At most 16 times as many are read ahead |
| `CHAT_ACTOR_INBOX`, `CHAT_ACTOR_IDLE` | `256`, `5m` |
| `CHAT_CACHE_BYTES` | `134217728`: memory for the logs of users. One with 1,000 remembered ids takes about 100 KB |
| `CHAT_FLUSH_DELAY` | `200ms` |
| `CHAT_PUSH_WAIT` | `5s` |
| `CHAT_MAX_TASKS_PER_USER` | `1000` |
| `CHAT_SWEEP_EVERY` | `60s` |
| `CHAT_BALANCE_AFTER` | `30s` without a change of any master, before this server asks for a shard of a server with at least 2 more. `0`: it never asks |
| `ZK_SESSION_TIMEOUT` | `10s` |
| `CHAT_KEEP_HISTORY` | `false`: a message is deleted when all devices have it, as the HLD says. `true`: it stays for its 30 days, and [a new phone gets it](journal.md#history-on-the-server). An experiment |
| `CHAT_ACK_BATCH` | `false`: one queue for all users of the server says when acks are saved, instead of a timer for each user |
| `CHAT_ACK_BATCH_COUNT`, `_DELAY` | `512`, `200ms`: acks are saved when so many wait, or so long after the first of them |
| `CHAT_ACK_BATCH_BYTES` | `67108864`: memory for waiting acks. From 70% they are saved at once, from 90% new messages get `busy`, and at 100% new acks are left out: the device sends them again |
| `CHAT_ACK_BATCH_WRITES` | `64` users whose acks are saved at the same time |
| `CHAT_RELAY` | `true`: this server gives copies and ticks to the other logs itself, [without Kafka](../contracts/events.md#consumer-rules), and a server that gets ticks gathers those of one user for 150 ms |
| `CHAT_PLAIN_PROVES` | `true`: a plain write that BookKeeper has taken shows that this server is still the master, and nobody asks ZooKeeper |
| `CHAT_LANES`, `CHAT_LANES_WAIT` | `false`, `5ms`: pushes, copies and ticks to one server share a stream |

**Rules for correct ticks.** They are always on:

- An entry with the ticks of several records gets an id [made of all of them](../contracts/events.md#consumer-rules).
- A new website starts at what some device and also the phone have confirmed, not at the end of the log.
- An answer that saves nothing waits until a write in BookKeeper has shown that this server is still the master.
- A member's log takes a group message only [after the one](../contracts/events.md#consumer-rules) that its sender had sent before.
- A tick names the messages that its reader never gets because he had blocked the sender, and the times of messages that have expired before any device had them.

## Metrics

`chat_send_total{result}`, `chat_send_seconds`, `chat_delivery_seconds` (saved to queued on a connection), `chat_batch_requests`, `chat_batch_result_total{result}`, `chat_plain_write_total{result}` (`saved`, `unknown`, `not_confirmed`), `chat_actors`, `chat_cache_bytes`, `chat_cache_total{result}`, `chat_tasks_waiting`, `chat_oldest_task_seconds`, `chat_master{shard}`, `chat_epoch{shard}`, `chat_takeover_seconds`, `chat_fenced_total`, `chat_fanout_wait_seconds{topic}`, `chat_settle_seconds` (from a copy or tick to the moment when every log has it), `chat_direct_tasks_total{reason}` (copies and ticks that the master gives to the logs without Kafka), `chat_settle_reports_total{result}`, `chat_entries_taken{kind}` (entries that other servers gave to this one and that are not answered yet). With `CHAT_ACK_BATCH` also `chat_ack_*`: the acks that wait, their memory, and what became of them.

The storage has `chat_bk_*`: entries, changes and bytes written, time until an entry is saved, what is on its way, ledgers, checkpoints and their time, reads, rows and memory.

## Tests

- **Planning, with tables:** first message, next, repeated, wrong previous, hidden, unblocked after hidden, edit at 15:00 and 15:00.001, delete at 3 hours, admin delete, retry of an old accepted edit, cursor at, below and above `log_seq`, inherited cursor, three devices with different cursors.
- **Property:** after random requests, `Apply(batch)` gives the same state as loading from the store.
- **Actor with a fake store that fails before or after a write:** every answer `SAVED` is in the store, once.
- **A shard that comes back to a server:** the first sweep finds what the master in between has left, also if nobody connects. It names its epoch, so an old state never answers it.
- **Two masters on one store:** the lower epoch gets `ErrConflict` after a claim; before a claim its write is found by the new one.
- **Plain writes and a new master:** taking the number, the load, the write and the question to ZooKeeper in every order. The old master accepts the ticks only if the new one finds them.
- **Whole logs and whole clusters in memory:** `internal/onelog` (one user, a failure at every call) and `internal/simulation` (three servers, with lost, late and half-done writes) compare what people got with what was confirmed. Cases about Kafka always go through Kafka, and `TestRelay` always uses the relay, whatever `-relay` and `-proves` say.
- **Real servers:** `internal/integration` runs three Chat servers with BookKeeper, Kafka, Redis and ZooKeeper in containers, and kills, pauses and stops them.
- **Storage:** `internal/storetest` has one set of tests for the fake in memory and for `internal/bkstore`, and `bkstore` has its own for crashes at every step, old writers, checkpoints, and deletes. **Real ZooKeeper:** takeover, ring change, session loss, evening out, a handover that breaks off at each step.

## Build steps

1. `shardroute`: slots, ring, watcher, with ring tests (100 to 101 shards moves about 1%).
2. `userlog` planning for direct messages, with tables.
3. The store and the shared store tests.
4. Actor and registry with the fake store.
5. `Send`, `Attach`, `AckLog` on one server without ZooKeeper: two clients can talk.
6. Candidate, claim, takeover, sweep, forwarding.
7. Tasks to Kafka, copy and ticks consumers, push tasks.
8. Slaves and `Follow`.
9. Group messages, edits, deletes, reactions, reads.
10. Consumers for `user.events` and `group.events`, account deletion, daily check.
