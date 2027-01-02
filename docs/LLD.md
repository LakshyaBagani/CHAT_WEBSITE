# Chat App: Low-Level Design

How the services are built. It follows the [high-level design](HLD.md) and the [service split](MICROSERVICES.md). Where this document and a contract differ, the contract wins.

| Contracts | |
|---|---|
| [WebSocket](contracts/websocket.md), [HTTP](contracts/http-api.md) | Between the apps and the backend |
| [Kafka](contracts/events.md), [Redis](contracts/redis.md), [Storage](contracts/storage.md) | Topics, keys and tables |
| `proto/` | gRPC services and event types |

| Services | |
|---|---|
| [connection](lld/connection.md), [chat](lld/chat.md), [user](lld/user.md), [group](lld/group.md) | [presence](lld/presence.md), [media](lld/media.md), [call](lld/call.md), [notification](lld/notification.md) |

**Contents:** [1 Ids and types](#1-ids-and-types) · [2 Login and tokens](#2-login-and-tokens) · [3 Shard routing](#3-shard-routing) · [4 Chat storage and write path](#4-chat-storage-and-write-path) · [5 Cache and failover](#5-cache-and-failover) · [6 Outbox, tasks and copy workers](#6-outbox-tasks-and-copy-workers) · [7 Delivery, cursors and ticks](#7-delivery-cursors-and-ticks) · [8 Observability](#8-observability) · [9 Resilience](#9-resilience) · [10 Configuration](#10-configuration) · [11 Ports and local setup](#11-ports-and-local-setup) · [12 Code layout](#12-code-layout) · [13 Tests](#13-tests) · [14 Build plan](#14-build-plan) · [15 Crash walkthroughs](#15-crash-walkthroughs) · [16 Choices made in the LLD](#16-choices-made-in-the-lld)

---

## 1. Ids and types

| Id | Form | Made by |
|---|---|---|
| `UserID`, `GroupID`, `DeviceID` | UUIDv7 | Server |
| `MessageID`, `CallID` | UUIDv7 | App, before sending |
| `FileID` | UUIDv4, because knowing it is the permission to download | Media |
| `ConnID` | UUIDv4, new for each WebSocket | Connection |
| Event id | UUIDv7, or UUIDv5 of the source row | Service that writes the event |

- Each service declares its own Go types (`type UserID uuid.UUID`). Protobuf and JSON carry ids as lower-case text. Ids are parsed at the edge; inside, only the typed form is used.
- **Message id check:** version 7 only. The time inside it is not trusted for anything.
- **Chat reference:** kind and id, from one user's point of view. In a direct chat, A sees `d:<B>` and B sees `d:<A>`.
- **Three numbers must not be mixed up:**

| Number | Meaning | Same for every user? |
|---|---|---|
| `saved_at_ms` | Position in the chat: when the server first saved the message | Yes |
| `seq` | Position in one user's log. Used for delivery and acks | No |
| `rev` | Count of batches written to one user's partition. Used by the cache and by writes | No |

`saved_at_ms` cannot drive delivery: a group copy can arrive after a message with a later time, and a cursor on time would skip it.

`saved_at_ms = max(now, last_saved_at_ms of this partition + 1)`. It therefore always grows within the partition that saves the message first: the receiver's for direct chats, the sender's for groups. That is why "everything up to this position" is exact for one sender in one chat. Servers keep their clocks in step with NTP.

---

## 2. Login and tokens

| Token | Form | Life |
|---|---|---|
| Access | JWT, ES256 | 10 minutes |
| Refresh | `<device id>.<generation>.<HMAC-SHA256>`; the key is a server secret plus a random salt for each session. The token itself is not stored | Phone: until logout. Website: 7 days from the last use |

Claims: `iss` = `chat-user`, `aud` = `chat-api`, `sub` = user id, `did` = device id, `dk` = `phone` or `web`, `iat`, `exp`, `jti`. The header has `kid`.

**Keys.** `make keys` creates a P-256 key pair in `deploy/keys/`, which must be added to `.gitignore`. User signs with the newest key and serves all public keys at `/.well-known/jwks.json`. To change keys: add the new public key, wait 10 minutes, sign with it, remove the old one after another 10 minutes.

**Refresh** raises the generation, which makes a new refresh token. If the answer gets lost, or two browser tabs refresh at once, the token before it is still accepted for 60 seconds, and the answer is **the same** new token. Two answers can therefore never replace each other's cookie with a dead one. An older token means it was copied, so the device is removed (`TOKEN_REUSED`).

**Gateway.** Envoy filters, in this order. This setup was tested on Envoy 1.39.6 with a header token, a cookie token, forged headers and the per-user limit.

1. `header_mutation` removes `x-user-id`, `x-device-id`, `x-device-kind` from the request.
2. `jwt_authn` checks the token from the `Authorization` header or the cookie `chat_at`, with the keys from User (cached 5 minutes), and sets the three headers from the claims (`claim_to_headers`).
3. `local_ratelimit` with an empty descriptor value for `x-user-id` and `max_dynamic_descriptors`, which gives each user their own bucket. Login paths use the client address instead.
4. `router`.

| Path | To | Token |
|---|---|---|
| `/v1/ws` | Connection; WebSocket upgrade, no route timeout | yes |
| `/v1/auth/otp`, `/v1/auth/verify`, `/v1/auth/refresh`, `/v1/link/sessions` | User (30 s for the link poll) | no |
| other `/v1/auth`, `/v1/link`, `/v1/me`, `/v1/users`, `/v1/devices`, `/v1/account`, `/v1/blocks`, `/v1/contacts` | User | yes |
| `/v1/groups` | Group | yes |
| `/v1/media`, `/v1/transfers` | Media | yes |
| `/v1/push`, `/v1/mutes` | Notification | yes |
| `/v1/calls` | Call | yes |
| anything else, including `/internal` and `/.well-known` | 404 | |

Services trust the three headers because only the gateway can reach their HTTP ports. Between services the user id is a normal request field.

**After a device is removed:** its WebSocket is closed within about a second, Chat refuses to attach it, and its refresh token is gone. An access token can still be used for HTTP until it expires, at most 10 minutes. User checks the device on each of its own requests, so account changes stop at once.

---

## 3. Shard routing

Package `shared/shardroute`, used by Connection and Chat.

```go
type Slot uint16                       // 0..4095
func SlotOf(user uuid.UUID) Slot       // xxhash64(16 id bytes) % 4096

type Ring struct { Version int32; VNodes int; Shards []ShardID }
func (r *Ring) Owner(s Slot) ShardID

type Master struct { Shard ShardID; Addr string; Epoch int64 }
type Table struct{ /* immutable: ring + masters */ }
func (t *Table) MasterOf(user uuid.UUID) (Master, bool)

type Watcher struct{ /* ... */ }
func (w *Watcher) Run(ctx context.Context) error
func (w *Watcher) Table() *Table       // atomic.Pointer, never blocks
func (w *Watcher) Changes() <-chan struct{}  // buffer 1, "look again"
```

**Consistent hashing with slots.** A user id is hashed to one of 4,096 slots, and the slot is placed on the ring. Each shard has 128 virtual nodes at `xxhash64("<shard>#<i>")`; a slot at `xxhash64("slot#<n>")` belongs to the next node clockwise. Slots add one thing to the plain ring: a fixed list of places to look for unfinished work after a crash (hints). The number of slots can never change, because it says to which shard a user belongs.

**ZooKeeper paths**

| Path | Kind | Content |
|---|---|---|
| `/chat/ring` | permanent | `{"vnodes":128,"shards":["s0","s1"]}`. Its ZooKeeper version is the ring version |
| `/chat/epoch` | permanent | The last master number given out, one counter for all shards |
| `/chat/shards/<id>/candidates/n_` | ephemeral, sequential | `{"addr","instance"}` for each server of the shard |
| `/chat/shards/<id>/master` | ephemeral | `{"addr","instance","epoch"}` |
| `/chat/handover` | ephemeral | `{"shard","to","epoch","released"}`, only while a shard moves to another server |

`chat ring init <shard>...` creates the ring, and `chat ring add|remove <shard>` changes it. They are commands of the Chat program (`/service` in its image). Servers never change the ring.

**Becoming master.** The candidate with the lowest number tries; the others watch the one before them. One ZooKeeper transaction does all of this, or nothing:

1. check that `/chat/ring` still has the version this server read;
2. check that its own candidate node still exists;
3. set `/chat/epoch` to the old value + 1, only if it did not change;
4. create `/chat/shards/<id>/master` with that number.

When the ring changes, a master repeats steps 1 to 3 and updates its `master` node, so it gets a new number.

**Why one counter for all shards.** A user can move from shard s0 to s1. If each shard counted on its own, s1's number could be lower than s0's, and s1 would be locked out. With one counter, and the ring check in the same transaction, a number given out under a newer ring is always higher.

**Losing ZooKeeper.** The session timeout is 10 s. When the client reports "disconnected" (after about 6.7 s of silence, or at once if the socket closes), the server stops accepting work for all its shards. If the same session comes back and the `master` node is still its own, it goes on with the same number. If the session has expired, it drops everything and becomes a candidate again.

**Evening out.** After crashes one server could stay the master of every shard. So a server asks for a shard if all of this is true: it is a candidate for it; the master has at least 2 shards more than it; no master has changed for `CHAT_BALANCE_AFTER` (30 s); BookKeeper answers it.

1. The asking server creates `/chat/handover`. There is only one, so only one shard moves at a time. Then it reads all masters again, and gives up if one has changed.
2. It writes the number of the master that shall stop.
3. The master stops accepting work, finishes its writes, and writes `released`. Its `master` node stays, so nobody else steps in.
4. The asking server becomes master in one transaction: steps 1 to 3 of an election, delete the old `master` node, create its own, delete `/chat/handover`.

Each move makes the numbers more even, so shards cannot move back and forth. If something fails or takes too long (30 s for the master to finish, 2 s for step 4), the usual election goes on, and the asking server waits twice as long before it tries again. The database protects the data as always: the new master has a higher number.

The users of the shard wait while the old master finishes, normally for less than 0.3 s. Connection repeats their requests in that time. Every server ends with its fair part if the servers are in groups and all servers of a group are candidates for the same shards: for example servers 1 to 3 for `s0` to `s2`, and servers 4 to 6 for `s3` to `s5`.

**Calling a shard.** Connection calls the master from its table. On `UNAVAILABLE` it waits for a table change or 200 ms and tries again, within the time limit. Other services call any Chat server by its Kubernetes name; that server passes the call to the master. `x-chat-hops` stops loops after 2 hops.

---

## 4. Chat storage and write path

### 4.1 One log for each user

All users of a shard are in one log of BookKeeper, the [range](contracts/storage.md#1-bookkeeper-the-logs-of-chat) of the shard. Its master applies each change to the state of the user: waiting messages, ids, the last id of each device in each chat, device cursors and tasks. One change is saved completely or not at all, so "check the duplicate, save the message, save the task" is one step.

Messages, edits, deletes, reactions, ticks, "read on another device", group changes, missed calls and mutes are all entries in this log. They share one way of delivery, confirmation and deletion.

### 4.2 One goroutine for each active user

On the master, each active user has one goroutine (an "actor") that owns the user's cached state. Requests go into its inbox (256 places). It takes everything that waits, up to 32 requests or 64 KB, plans them one after the other against its state, and writes **one** batch. So:

- there is no lock around a database call;
- two retries of one message cannot run at the same time;
- a busy user, for example the sender in an active group, needs fewer batches than messages.

A full inbox answers `RESOURCE_EXHAUSTED`, which the app sees as `busy` and sends again.

### 4.3 Saving a direct message (A to B)

On the master of **B's** shard:

1. The handler checks the shape, and reads both `acl:user` entries from Redis. B unknown or deleted: `UNKNOWN_CHAT`. A blocked B: `YOU_BLOCKED_USER`. B blocked A: go on with `hidden = true`.
2. B's actor looks up the message id:

| Known id? | `prev_id` equals the last id of this device in this chat? | Result |
|---|---|---|
| yes, same sender and device | | `DUPLICATE` with the original time |
| yes, someone else's | | `ID_CONFLICT` |
| not in cache | yes | Go on. The range knows all ids of 60 days and refuses a duplicate that the cache does not know |
| not in cache | no | Read the `id` row. Found: as above. Not found: `PREV_MISSING` with the last id |

3. For an edit, delete or reaction, it reads the target's `id` row. Edit and delete: the target must exist, be in this chat and be from A (`NOT_ALLOWED` otherwise); 15 minutes and 3 hours are checked against `saved_at_ms`. A reaction only needs a well-formed target id, because the target can be older than the records. If the target's row is hidden, the change is hidden too.
4. It writes a hint if the user has none, then the batch: static columns, `id`, `last`, `msg`, and tasks: copy to A's log, push to B's phone, and a media link if there is a file. When `hidden`, there is no `msg`, push or media link.
5. The ack goes back only after 2 of 3 bookies have the batch on their disks.
6. B's connected devices get the entry.

The duplicate check comes before every rule, so a retry of an accepted edit gets its ack even after 15 minutes.

### 4.4 Saving a group message

The same on the master of the **sender's** shard, with these differences: Redis is asked for `_send` and the sender's role; admins may delete other people's messages; the target of an edit or delete is looked up in the sender's own log, which has the `id` row of every message they received. With `_send = admins`, members may still react and delete their own messages.

The entry goes into the sender's own log, for their other devices. The copy task goes to every member.

### 4.5 Unknown results

An append without an answer may or may not have been saved.

1. The range stops. All open requests are answered with `UNAVAILABLE`, and the actors throw their states away.
2. The range is opened again, by this master or by the next one. This closes the ledger: BookKeeper looks for the last entry that a quorum can have, and everything up to there counts. Nothing can be added after it any more.
3. The app sends the message again. If the first try was saved, the answer is `DUPLICATE`.

So an entry that was still on its way cannot appear later. A batch also names the `rev` it was made for, and the range refuses it if the user has another one.

### 4.6 How an old master is stopped

The number from ZooKeeper protects nothing by itself, because a paused server does not know that time has passed. The storage has to refuse the write:

- A new master opens the range. First it **fences** the last ledger: the bookies then refuse every entry of the old writer. Then it puts its own number into the manifest in ZooKeeper, only if nobody else has changed it.
- Before its first write for a user, a master **claims** the user by putting its number into `owner_epoch`.
- Every batch has `owner_epoch` and `rev`. The range refuses a lower number, or another `rev`.

| Entry of the old master | Result |
|---|---|
| A quorum had it before the fence | It is saved and valid. The new master reads it with the rest of the ledger |
| It came later | It is refused. No ack is sent, and the app sends the message to the new master |

A plain change (a copy, a tick, a read) needs no number in `owner_epoch`. It is an entry of the same ledger, so the fence refuses it too: if BookKeeper has taken it, the writer was still the master. Only then somebody hears "saved". [How Chat saves](lld/journal.md) says more.

### 4.7 Deleting

After an ack, the actor computes the lowest cursor of all devices that are not removed. When the user has been quiet for a short time, one change deletes all entries up to it. The bytes leave the disks later, with their ledger: [storage 1.5](contracts/storage.md#15-checkpoints-and-deletes).

Ids stay for 60 days from the save: at most 30 days waiting, plus 30 days after deletion. `last` rows, cursors and numbers have no time limit.

---

## 5. Cache and failover

- **Cache:** the actor's state: static columns, device cursors, waiting messages, tasks, the last 1,000 ids and the `last` rows used recently. Total memory is limited (`CHAT_CACHE_BYTES`); the least recently used idle actors are stopped first.
- **Order:** BookKeeper first, then memory. If applying a change to memory fails, the state is dropped.
- **Slaves** open `ReplicaService.Follow` to the master of each shard they belong to. Each saved batch is sent as a `CacheUpdate` with `from_rev` and `to_rev`. A slave applies it only if its copy is at `from_rev`, and drops its copy otherwise. A slave that cannot keep up (1,000 waiting updates) is disconnected and starts empty.
- **Takeover:** for the first request of each user, the new master claims the user and gets his numbers. If the cached `rev` equals the stored one, the cache is right and only what plain changes have saved is read. Otherwise it loads everything from the range, which has the rows in memory or on the local disk.
- **Finding unfinished work:** the new master reads the hints of its slots (32 at a time) and starts the actors named there. It repeats this sweep every 60 seconds, which also finds work left by an old master that was paused.
- **Devices:** Connection servers see the new master, or the new ring, and send `Attach` again for the affected devices, spread over 2 seconds.

---

## 6. Outbox, tasks and copy workers

**User, Group, Media:** an `outbox` table, written in the transaction of the change. One relay goroutine per database holds an advisory lock, sends rows in order and deletes them when Kafka confirms.

**Chat:** tasks in the user's log play the same part. The actor sends them in order:

| Task | Sent to | When |
|---|---|---|
| Copy | `chat.copies`, key = owner of the log | At once |
| Ticks | `chat.receipts`, key = original sender | At once |
| Media link | `chat.media-links` | At once |
| Push | `notify.push` | If no phone is connected: at once. If one is: after 5 seconds without its ack. If the ack comes first, the task is dropped |

Finished tasks are noted with the next write for the user, at most 30 s later. If Kafka is down, tasks stay in the log and are tried again after 200 ms up to 30 s. A user with 1,000 waiting tasks answers `busy` to new messages: nothing is dropped, the phones wait.

**Hints.** The actor saves a hint (user, epoch) before its first batch with a task, and deletes it when it stops because it is idle and no task is left. When mastership is lost, hints stay. It never deletes a hint with a higher epoch.

**Copy workers** run in every Chat server, master or slave, as consumers of `chat.copies`:

1. Read the member list from Redis **now**, not when the message was saved. Leave out the sender.
2. Group the members by shard, and call `Append` on each master, at most 256 items or 1 MB in a call, 16 calls at a time (`CHAT_FANOUT_CALLS`).
3. Items answered with `RETRY`, and failed calls, are tried again. The member list is read again first, so someone removed in the meantime gets nothing.
4. If a shard has not answered for 60 seconds, the rest goes to `chat.copies.retry` with the missing users, and the partition moves on.

Records with one key are handled in order, so a sender's messages reach each member in order. The one exception is step 4: a later message can then arrive first. It is shown at once and the earlier one takes its place above it.

**Is one membership check enough?** Someone is removed and the removal is confirmed at time T. A message sent after T is saved after T, so its copy task reads the list after T and leaves them out. A message that was sent before T may still be copied to them; it was sent while they were a member. No message sent after the removal can reach them, however long a worker is paused.

**Ticks workers** collect the records of up to 200 ms for one user into one entry.

---

## 7. Delivery, cursors and ticks

**Cursor.** Each device has `acked_seq` in its `dev` row. The device confirms with one number, because entries reach it in order over one connection.

**Sending.** The actor keeps, for each connected device, its route and `sent_seq`. It sends entries after `sent_seq` with `ConnectionService.Push`, at most 256 or 256 KB at once and at most 512 unconfirmed.

| Push answer | The actor |
|---|---|
| `QUEUED` | raises `sent_seq` |
| `NOT_CONNECTED`, `SLOW` or an error | forgets the route. The device attaches again when it reconnects |

If entries stay unconfirmed for 30 seconds on a connected device, they are sent again from the cursor.

**Finding devices.** `Attach` gives the route. An actor that starts without one reads `conn:user:{id}` from Redis.

**Acks** change the memory at once and are written together after at most 200 ms. A crash in between only means that entries are sent again, and the app ignores what it has.

**New devices**

| Device | Cursor starts at | Why |
|---|---|---|
| Website | The current `delivered_seq` | Older chats come from the phone. It also gets what no device has confirmed yet: otherwise its first ack would give those messages a false double tick |
| Phone, with a previous phone | The previous phone's cursor | Everything the old phone had not confirmed goes to the new one |
| First phone | 0 | |

User calls `RegisterDevice` **before** it hands out tokens, so no message can be deleted without the new device being counted.

**Delivered.** When any device confirms, the actor looks at the messages between `delivered_seq` and the new number, and finds the highest position for each (sender, chat). In one batch it raises the cursor and `delivered_seq`, deletes what all devices have, and adds a ticks task. Edits, deletes, reactions and the user's own messages cause no ticks.

**Read.** The app sends one position for each sender. The server cannot work this out: in a group, a message with an earlier time may not have arrived yet, and must not be marked as read. The actor adds a `read_sync` entry for the user's other devices, a ticks task and a task that removes the notification. For a direct chat the sender must be the other person; for a group both must be members.

**Counting.** Ticks arrive in the sender's log, wait there like messages, and are counted by the sender's app.

---

## 8. Observability

**Logs.** `log/slog`, JSON, to stdout and to the collector. Fields: `service`, `instance`, `trace_id`, `span_id`, and where known `user_id`, `device_id`, `message_id`, `chat_id`. Types that hold secrets (`OTP`, `Token`, `Phone`, message content) implement `slog.LogValuer` and print `[hidden]`; phones print the last 2 digits. A test in `shared/logging` checks this.

**Failed and slow requests.** `shared/telemetry` writes a `WARN` line for each of these:

| `kind` | Failed | Fields |
|---|---|---|
| `http` | Status 500 or more | `route`, `status` |
| `rpc` | `UNKNOWN`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `UNIMPLEMENTED`, `INTERNAL`, `UNAVAILABLE`, `DATA_LOSS` | `method`, `code` |
| `dependency` (a call to another system) | An error or a timeout, for other services the codes above | `dependency`, `operation`, `result`, and `err` or `code` |

The other codes are answers, or the caller has left. A line also has `msg` (`failed` or `slow`) and `duration_ms`. Slow is everything that takes `LOG_SLOW_MS` or longer, except streams, WebSockets and the link poll, which last long on purpose. For the same problem there are at most 5 lines a second; the next line then says in `skipped` how many were left out. The gateway and the databases do the same for their part, see [deploy/README.md](../deploy/README.md#finding-out-what-went-wrong).

**Traces.** OpenTelemetry through gRPC (`otelgrpc`), HTTP (`otelhttp`) and Kafka headers. Connection starts a new trace for each frame. The trace headers of a request are stored in the tasks it makes (`TaskRow.trace`), so the copy continues the same trace. The collector keeps all traces with an error or longer than 500 ms, and 1% of the rest.

**Metrics.** Prometheus format on the admin port. Every service has:

| Metric | Labels |
|---|---|
| `rpc_server_duration_seconds` | `method`, `code` |
| `http_server_duration_seconds` | `route`, `status` |
| `dependency_duration_seconds` | `dependency`, `operation`, `result` |
| `breaker_open` | `dependency` |
| `kafka_consumer_oldest_seconds`, `kafka_consumer_failed_total` | `topic` |
| `outbox_oldest_seconds` | |

Never use ids as labels. Service documents list the extra metrics.

**Health,** on the admin port: `/healthz` answers 200 while the process runs. `/readyz` answers 200 when it can work: its own database is connected and it is not shutting down. A failing *other* service does not make it unready.

**Alerts:** send success under 99.99% (from `chat_send_total`), delivery p95 over 500 ms, copies or ticks older than 1 minute, any record in `failed.*`, a shard without a master for 30 s, `acl_unsynced_oldest_seconds` over 5 s.

---

## 9. Resilience

| Call | Limit for one try | Tries | Repeat safe because |
|---|---|---|---|
| App waits for `msg.ack` | 10 s | no limit, growing wait | Message id |
| Connection to Chat, `Send` | 1 s, 3 s in total | 3 | Message id |
| Other gRPC calls | 500 ms, 2 s in total | 3 | Each call in `proto/` can be repeated; exceptions are noted there |
| Redis | 100 ms (250 ms for a member list) | 2 | Reads, or scripts that check first |
| Bridge: any other call | 15 s, and not longer than the request | 1; 4 for a text that is not in memory | Reads; changes of the manifest name its version |
| Bridge: add to a log | 10 s, then the log is closed and opened again | **1** | Handled as in [4.5](#45-unknown-results) |
| PostgreSQL | 2 s per transaction | 1; 3 for serialisation errors | Transaction |
| Kafka send | 5 s | by the outbox or task | Event id |
| File storage | 5 s | 3 | |
| FCM, APNs, SMS | 5 s | 3; SMS 1 | Tag or `apns-id`; a second SMS would cost money and confuse |

- **Wait between tries:** 50 ms, doubling, at most 1 s, half of it random. Only `UNAVAILABLE`, `DEADLINE_EXCEEDED` and `RESOURCE_EXHAUSTED` are tried again. Only the direct caller retries, never two layers.
- **Connecting to Redis** may take 1 s, which is longer than a command waits. The pool goes on without the command and keeps the connection for the next one. So a Redis that is busy with many TLS handshakes does not have to start them again.
- **Breaker** (`sony/gobreaker`): one per dependency, and one per shard in Connection. It opens after 5 failures in a row, for 5 seconds, then lets one call through. For a shard in Connection, and for everything that Chat calls (Redis, User, Group, the other Chat servers, Connection), it opens for 0.5 seconds: a message needs the answer and nobody else can give it. A longer stop adds to each slow moment. When a server itself stands still for a moment, all its calls fail at once, which looks like a dependency that is down. `Send` has a breaker and 256 calls of its own there, so that slow calls of another kind do not stop messages.
- **Separate limits:** each client has its own number of concurrent calls: 256 for gRPC, 64 for Redis, 32 open entries for each shard in BookKeeper (`BK_IN_FLIGHT`), 20 connections for PostgreSQL.
- **Full queues:** see each service. In short: messages wait on the phone, a slow device is disconnected, typing and presence are dropped.
- **Shutdown,** at most 25 s after SIGTERM: `/readyz` fails; wait 2 s; stop accepting; Connection closes its sockets with 1001 over 10 s; finish running requests; stop consumers and commit; Chat writes waiting acks, removes its `master` and candidate nodes, so that a slave takes over at once; close clients; flush traces.

---

## 10. Configuration

Environment variables only, read once in `main` by `shared/config` into a struct. A missing or invalid value stops the start with a list of all problems. Secrets are never printed.

| Variable | Used by | Local value |
|---|---|---|
| `APP_ENV` | all | `dev`. `prod` refuses dev senders and the dev OTP outbox |
| `SERVICE_NAME`, `INSTANCE_ID` | all | set by Compose |
| `LOG_LEVEL` | all | `info` |
| `LOG_SLOW_MS` | all | `1000`: what takes longer gets a log line. `0`: only failures do |
| `HTTP_ADDR`, `GRPC_ADDR`, `ADMIN_ADDR` | all | `:8080`, `:9090`, `:9100` |
| `ADVERTISE_ADDR` | Connection, Chat | `<container>:9090`: how others reach this very server |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | all | `http://otel-collector:4317`; empty turns export off |
| `KAFKA_BROKERS` | all | `kafka:9092` |
| `REDIS_ADDR`, `REDIS_PASSWORD` | all but Media | `redis:6379` |
| `REDIS_TLS`, `REDIS_CA_FILE` | all but Media | `false`, empty: see [Connecting](contracts/redis.md#connecting) |
| `REDIS_WAIT_REPLICAS` | User, Group | `0` |
| `POSTGRES_DSN` | User, Group, Media, Notification | its own database and login |
| `BK_BRIDGE`, `BK_NAMESPACE` | Chat | `bridge-<n>:9500`, `chat` |
| `ZOOKEEPER_SERVERS` | Connection, Chat | `zookeeper:2181` |
| `USER_ADDR`, `GROUP_ADDR`, `CHAT_ADDR`, `CONNECTION_ADDR`, `PRESENCE_ADDR`, `CALL_ADDR`, `MEDIA_ADDR` | callers | `dns:///<service>:9090` |

Service documents list the rest. `deploy/.env.example` is committed with empty secrets. `make dev-secrets` creates `deploy/.env` with random values, which git ignores.

---

## 11. Ports and local setup

Inside the network every service uses 8080 (HTTP), 9090 (gRPC) and 9100 (health, metrics). On the host, everything listens on 127.0.0.1 only:

| Host port | What |
|---|---|
| 18080 | Gateway: the only address the apps need |
| 19901 | Envoy admin |
| 15432, 16379, 19092, 12181 | PostgreSQL, Redis, Kafka, ZooKeeper |
| 19000, 19001 | File storage API and console |
| 17880, 17881, 17882/udp | LiveKit |
| 13478 tcp and udp, 13500-13519/udp | coturn |
| 13000, 19090 | Grafana, Prometheus |
| 19101-19111 | Admin ports of our services, for the test client |

Ports 5432, 6379, 5000, 7000, 8093 and 54321-54323 belong to other programs on the development machine and must not be used. The Compose project is named `chatapp`; scripts touch only containers with that project label.

**Images** (tags checked on 2026-12-25)

| Image | Memory limit |
|---|---|
| `envoyproxy/envoy:v1.39.6` | 128 MB |
| `chatapp/bookkeeper` (BookKeeper 4.17.3, built here): 4 bookies, 3 bridges | 4 × 768 MB, 3 × 448 MB |
| `apache/kafka:4.4.0` (KRaft, heap 512 MB) | 1 GB |
| `postgres:18.7` | 384 MB |
| `redis:8.12.2` | 192 MB |
| `zookeeper:3.9.7` | 256 MB |
| `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | 256 MB |
| `livekit/livekit-server:v1.14.1` | 192 MB |
| `coturn/coturn:4.19.2` | 64 MB |
| Chat × 3 | 3 × 256 MB |
| Connection × 2 | 2 × 128 MB |
| User, Group, Presence, Media, Call, Notification | 6 × 96 MB |
| **Core total** | **about 8.5 GB** |
| Profile `observability`: `prom/prometheus:v3.17.0`, `grafana/grafana:13.4.1`, `grafana/loki:3.7.11`, `grafana/tempo:3.1.2`, `otel/opentelemetry-collector-contrib:0.167.0` | about 1.5 GB |

Docker has 12.5 GB, shared with other projects, so observability is a separate profile. Our images are built with `golang:1.27.3-alpine` and run on `gcr.io/distroless/static-debian12:nonroot`.

**File storage image.** The MinIO project has archived its repository and removed its images from Docker Hub and quay.io. `pgsty/minio` is a community build of the same server. Uploading in parts with signed addresses, refusing a wrong size and range downloads were tested with it. Pin it by digest. Media uses only plain S3 calls, so another S3 server can replace it.

**Chat locally:** 2 shards, 3 servers. Each server is a candidate for both shards, so each shard has 1 master and 2 slaves. At the start, a server waits 0 to 1 second, by a hash of (server, shard), before it becomes a candidate, so that the masters spread out.

**File addresses** are signed for `S3_PUBLIC_ENDPOINT` (`http://localhost:19000`), because the signature covers the host name that the app uses.

---

## 12. Code layout

```
go.work
proto/                      module .../proto; .proto files and generated Go side by side
shared/                     module .../shared
  logging/                  slog setup, hidden values
  config/                   environment into a struct
  telemetry/                traces, metrics, gRPC, HTTP and Kafka hooks, admin server
  testkit/                  containers for tests, fake clock, eventually()
  shardroute/               the one exception: ring, slots, ZooKeeper watcher
services/<name>/            module .../services/<name>
  cmd/<name>/main.go        config, wiring, start and stop order
  internal/<name>/          rules and flows, and the small interfaces they need
  internal/grpcapi/         gRPC handlers
  internal/httpapi/         HTTP handlers
  internal/<store>/         postgres, redis, bkstore: storage only
  internal/events/          outbox relay, consumers
  migrations/               0001_init.sql ...
deploy/                     compose files, envoy.yaml, topic list, dashboards
test/e2e/                   module .../test/e2e: Go test client and two-user test
bin/                        protoc plugins, ignored by git
```

The module prefix is `github.com/LakshyaBagani/CHAT_WEBSITE`. `go.work` uses Go 1.27.3.

`shared` stays small on purpose. The outbox relay, the Kafka consumer loop and the retry helper are about 100 lines each and are repeated in the services that need them, as the locked decision asks.

**Generating code:** `make proto` installs the plugins into `bin/` and runs

```
protoc -I proto --go_out=proto --go_opt=paths=source_relative \
  --go-grpc_out=proto --go-grpc_opt=paths=source_relative $(find proto -name '*.proto')
```

**Modules** (versions checked on 2026-12-25)

| Module | Version |
|---|---|
| `google.golang.org/grpc`, `google.golang.org/protobuf` | v1.86.0, v1.36.12 |
| `protoc-gen-go`, `protoc-gen-go-grpc` | v1.36.12, v1.6.2 |
| `github.com/coder/websocket` | v1.8.17 |
| `github.com/twmb/franz-go`, `.../pkg/kadm` | v1.22.5, v1.20.1 |
| `github.com/cockroachdb/pebble/v2` | v2.1.7 |
| `github.com/jackc/pgx/v5`, `github.com/pressly/goose/v3` | v5.14.0, v3.30.2 |
| `github.com/redis/go-redis/v9` | v9.24.1 |
| `github.com/go-zookeeper/zk` | v1.0.4 |
| `github.com/minio/minio-go/v7` | v7.4.1 |
| `github.com/golang-jwt/jwt/v5` | v5.4.0 |
| `github.com/livekit/protocol`, `github.com/livekit/server-sdk-go/v2` | v1.56.0, v2.20.1 |
| `github.com/nyaruka/phonenumbers` | v1.8.1 |
| `github.com/google/uuid`, `github.com/cespare/xxhash/v2` | v1.6.0, v2.3.0 |
| `github.com/sony/gobreaker/v2` | v2.4.0 |
| `golang.org/x/sync`, `golang.org/x/time`, `golang.org/x/oauth2`, `golang.org/x/net` | v0.25.0, v0.16.0, v0.38.0, v0.65.0 |
| `go.opentelemetry.io/otel`, `.../sdk`, `.../otlptracegrpc` | v1.48.0 |
| `go.opentelemetry.io/contrib/...` `otelgrpc`, `otelhttp`; `otelslog` | v0.73.0; v0.21.1 |
| `github.com/prometheus/client_golang` | v1.25.0 |
| `github.com/testcontainers/testcontainers-go` | v0.45.0 |

---

## 13. Tests

| Level | What | How |
|---|---|---|
| Unit | Rules, planning, state machines | Table tests, fakes, `testing/synctest` for time, `-race` |
| Store | Every query and migration | Real containers from `testkit`; tag `integration` |
| Contract | The fake and the real store behave the same | One shared set of tests for both |
| Service | One service with fake neighbours | gRPC over `bufconn`, HTTP with `httptest` |
| End to end | Two users and all services in Compose | `test/e2e`, only through the gateway |
| Failure | Kill or pause a container during traffic | `test/e2e`, tag `chaos` |

Test containers use random free host ports.

**The most important tests**

1. The same message from two goroutines at once: one row, two equal acks.
2. Pause the master (`docker pause`) while it handles messages, wait for the takeover, resume it: every acked message arrives, no `seq` is used twice, and the old master's writes are refused.
3. Stop Kafka: direct messages still arrive and group messages get their ack. Start it: copies, ticks and pushes follow.
4. `FLUSHALL` on Redis during traffic: no message is lost and nobody who was removed or blocked gets one.
5. Remove a member, and send as soon as the removal is confirmed: they never get the message.
6. Random crash points: a fake store fails before or after each write, and the flow is run again. The final state must be the same.

---

## 14. Build plan

| Step | Result | Shown by |
|---|---|---|
| 0 Foundation | `go.work`, `proto` with generated code, `shared`, Compose with all ready-made parts | `make up` is healthy; `make proto` changes nothing |
| 1 User | Login, tokens, devices, blocks, contacts | `curl` login through the gateway |
| 2 Connection | WebSocket with fake Chat, Presence and Call | Test client gets `welcome` |
| 3 Chat | Direct messages, offline, ticks, edits, failover | Two test clients talk; the master is killed |
| 4 Group | Groups, roles; group messages in Chat | Message to a group, member removed |
| 5 Presence | Online, last seen, typing | Two clients |
| 6 Media | Upload, download, transfer | File sent and opened, website linked |
| 7 Notification | Pushes to fake servers, muting | Offline phone gets one push |
| 8 Call | Direct and group calls | Signals exchanged, LiveKit room joined |
| 9 Together | All end-to-end and failure tests | `make e2e` |

A service calls a neighbour that is built later through an interface with a fake: for example, User uses a fake Chat until step 3.

Each step is done when the design is followed, the review is clean, `gofmt`, `go vet ./...` and `go test -race ./...` pass, and the demo works.

---

## 15. Crash walkthroughs

Each row asks: what if the server stops here, or the step runs twice?

**Direct message**

| After | Then |
|---|---|
| App saved it | The app sends it again |
| Hint saved, batch not | A hint without a task; the sweep removes it. The app sends again |
| Batch applied, ack lost | The app sends again and gets `DUPLICATE` with the same time |
| Ack sent, not delivered | Online devices: Connection attaches them to the new master. Phone offline: the push task is in the log and the hint leads to it |
| Task sent to Kafka, row not deleted | It is sent twice; the second copy finds the `id` row |
| Device saved it, ack lost | Entries are sent again after the next `Attach`; the app ignores and confirms them |
| Ack in memory, not written | The same |
| Ticks task sent twice | The app ignores an equal position |

**Group message:** as above, and: a copy worker that stops half-way leaves the offset uncommitted. The next worker repeats all members, and those with a copy answer `DONE`.

**Offline delivery and deletion:** a message is deleted only by a batch that also stores the cursors that allow it. If a device is registered at the same moment, its row is written by the same actor, before or after that batch, never in between.

**Edit and delete at the same time:** both are saved. The app lets the delete win in any order. If the original arrives last, the kept change is applied to it.

**Old master paused:** see [4.6](#46-how-an-old-master-is-stopped). What it can still do is harmless: push entries that devices already have or that are really saved, send tasks to Kafka again, delete hints with its own number.

**Kafka down:** messages are saved and acked; connected receivers of direct messages get them at once. Group copies, ticks and pushes wait. User, Group and Media keep events in their outbox. Ringing works for connected devices only.

**Redis data lost:** see [the Redis contract](contracts/redis.md#if-all-data-is-lost).

**Removing a member:** PostgreSQL commits, then Redis is written, then the answer is sent.

| Stops after | Then |
|---|---|
| The commit | No confirmation was given. A loop in Group finds `acl_synced_version < version` within 5 s and writes Redis. A repeat of the request also does it |
| Redis | The app repeats the request; the member is already gone; 204 |
| A reload running at the same time with the old list | Refused by the version check |

**Blocking:** the same with `acl_version`.

**Linking a website**

| Stops after | Then |
|---|---|
| Device row `pending` | The phone approves again: the same `link_id` finds the row |
| `RegisterDevice` | Repeat; the cursor stays where it was. If nobody repeats, the device is removed after 10 minutes and Chat stops waiting for it |
| Device active, website has no token | The website asks again while the session lasts. Otherwise the device is removed after 10 minutes, because it never got a session |
| Any part of the history | Both sides ask `GET /v1/transfers/{id}` and go on |

**New phone:** the old phone stays logged in until `transfer_closed`. The new phone starts at the old phone's cursor, so what the old phone had not confirmed reaches it even if the old phone is never used again. If User is down when the transfer closes, the event waits. If nothing happens for 7 days, the transfer closes as `expired` and the old phone is logged out.

---

## 16. Choices made in the LLD

The high-level design left these open.

1. **Slots on the ring** (4,096), to find unfinished work after a crash.
2. **One master number for all shards**, and `owner_epoch` plus `rev` in every write.
3. **`seq` for delivery, `saved_at_ms` for position.** The high-level design speaks only of the save time.
4. **All lasting events use one log for each user**, including ticks, group changes and missed calls.
5. **One goroutine for each active user**, with several requests in one batch.
6. **Id records live 60 days from the save**, instead of exactly 30 days after deletion. This avoids a second write; at most twice as many ids are kept as estimated.
7. **Copies and ticks go through Kafka**, fed by task rows. Kafka therefore holds message text for up to 3 days (7 days for failed copies), so its disks must be encrypted.
8. **A push is sent 5 seconds after the message** if a connected phone does not confirm it.
9. **Read updates name one position for each sender.**
10. **A blocked sender's calls ring on their side only**, and stop as "no answer". Someone who blocked you also hides their online status from you.
11. **You cannot message someone you have blocked** until you unblock them.
12. **Refresh token:** replaced on each use, with 60 seconds for repeats, which get the same new token. Access tokens last 10 minutes.
13. **OTP waits** are tied to an id the app makes at install. The limit of 3 OTPs an hour for each number bounds guessing even if someone changes that id.
14. **History transfer:** parts of up to 100 MB, at most 10 waiting. An unused transfer closes after 7 days, which logs out the old phone.
15. **A file id is the permission to download** (random, only inside the message).
16. **A file whose last link is removed** is deleted 1 hour later, so that a forward on its way is not broken.
17. **The last admin who leaves** is replaced by the member who joined first.
18. **Adding members** is for admins by default; changing the name and sending is open to all.
19. **Reactions cause no push.** A mention in a muted chat causes none either.
20. **No last seen after Redis lost its data**, until the user closes the app again.
21. **`REDIS_WAIT_REPLICAS=1` in production**, so that a confirmed removal survives a Redis failover.
22. **MinIO from a community image**, because the official images are gone.
23. **Redis keeps nothing on disk.** After a restart it is empty and is filled from PostgreSQL, because an old copy on disk could bring back a removed member.
24. **The shard-routing package** in `shared` is the one exception to "shared is only for logging, settings, tracing and test helpers".
25. **The masters even out by themselves,** one shard at a time. The server with fewer shards asks, so the next master is surely alive.
