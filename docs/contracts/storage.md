# Storage contract

Cassandra holds chat data and belongs to Chat only. PostgreSQL holds one database per service: `user_db`, `group_db`, `media_db`, `notification_db`. No service reads another's tables. Presence, Call and Connection keep their data in Redis only, see [redis.md](redis.md).

Migrations are numbered SQL files in `services/<name>/migrations`, run before the new code starts.

---

## 1. Cassandra: keyspace `chat`

Replication: `NetworkTopologyStrategy`, 3 copies in production, 1 locally. Writes and reads use `LOCAL_QUORUM`; the Paxos phase uses `LOCAL_SERIAL`.

**`commitlog_sync: batch` on every node.** The default, `periodic`, confirms a write up to 10 seconds before it is on the disk. If the nodes that have it crash together, a message with a single tick is lost, and its `seq` is given out again. With `batch`, a node confirms after the disk has the write; writes that wait together share one flush.

### 1.1 `user_log`

Everything Chat knows about one user is one partition, so every change is one atomic, conditional batch.

```sql
CREATE TABLE chat.user_log (
  user_id          uuid,
  kind             text,      -- 'dev' | 'hid' | 'id' | 'last' | 'msg' | 'task'
  sort_key         text,
  owner_epoch      bigint  static,  -- number of the master that owns this user
  rev              bigint  static,  -- grows by 1 with every batch
  log_seq          bigint  static,  -- last seq given out; with CHAT_SPLIT_RECEIPTS or CHAT_JOURNAL up to 1,000 higher, see 1.3 and 1.4
  last_saved_at_ms bigint  static,  -- last save time given out in this partition
  delivered_seq    bigint  static,  -- highest seq confirmed by any device
  deleted          boolean static,  -- account deleted: refuse and discard
  devices_checked_at_ms bigint static,
  body             blob,            -- protobuf, see chat/v1/storage.proto
  PRIMARY KEY ((user_id), kind, sort_key)
) WITH CLUSTERING ORDER BY (kind ASC, sort_key ASC)
  AND compaction = {'class': 'LeveledCompactionStrategy'};
```

| kind | sort_key | body | TTL |
|---|---|---|---|
| `msg` | seq, 16 hex digits | `LogEntry` | 30 days |
| `id` | message id or entry id | `IdRow` | 60 days |
| `last` | `<d or g>:<chat id>:<device id>` | `LastRow` | none |
| `task` | `<seq, 16 hex digits>:<n, 2 digits>` | `TaskRow`, with the trace headers of its request | none |
| `dev` | device id | `DeviceRow`; `complete_until_ms` only with `CHAT_FIX_EXPIRED_TICKS` | none; 60 days once REMOVED |
| `hid` | the sender, or `*` for all | `HiddenRow`; only with `CHAT_FIX_BLOCKED_TICKS` or `CHAT_FIX_EXPIRED_TICKS` | none |

`<d or g>:<chat id>`: `d` and the other person's user id, or `g` and the group id, from the view of the log's owner.

**`hid` rows** say which messages no device ever got, so that a tick does not cover them: `except` in the [WebSocket contract](websocket.md#4-the-log). Both settings are off by default. Before one is turned on, Connection needs a version that knows the field, and then every Chat server one that knows the row: an older slave refuses it. The apps can follow later; until then they show what they show today. The settings can be turned off again at any time. The rows then stay, also when the account is deleted, and nothing reads them.

**Every write is one batch of this form.** There are no other writes to this table, except the deletes of 1.4.

```sql
BEGIN BATCH
  UPDATE chat.user_log SET rev = :rev+1, log_seq = :seq, last_saved_at_ms = :t, delivered_seq = :d
    WHERE user_id = :u IF owner_epoch = :epoch AND rev = :rev;
  INSERT INTO chat.user_log (user_id, kind, sort_key, body)      -- new ids only
    VALUES (:u, 'id', :message_id, :id_row) IF NOT EXISTS USING TTL 5184000;
  INSERT INTO chat.user_log (...) VALUES (:u, 'msg', ...) USING TTL 2592000;
  INSERT INTO chat.user_log (...) VALUES (:u, 'last', ...);
  INSERT INTO chat.user_log (...) VALUES (:u, 'task', ...);
  DELETE FROM chat.user_log WHERE user_id = :u AND kind = 'msg' AND sort_key <= :min_acked;
  DELETE FROM chat.user_log WHERE user_id = :u AND kind = 'task' AND sort_key = :done;
APPLY BATCH;
```

Rules:

- Use `INSERT` for rows, never `UPDATE`. A row made by `UPDATE` with a TTL behaves differently when its columns expire.
- Static columns are always written without a TTL, so the epoch and counters survive when every row has expired.
- An expired `id` row counts as "not exists".
- Never set `USING TIMESTAMP`: conditional batches do not allow it, and Paxos already gives later writes later timestamps.
- Never mix in an unconditional write to this table: its timestamp would come from another clock. Plain writes have tables of their own (1.3). Only `CHAT_JOURNAL` deletes old rows without a condition (1.4).
- The driver must not retry or speculatively repeat these batches. Chat handles unknown results itself ([LLD section 4.5](../LLD.md#45-unknown-results)).

**Claim**, before the first write of a master to a user:

```sql
SELECT owner_epoch, rev, ... FROM chat.user_log WHERE user_id = :u LIMIT 1;  -- at LOCAL_SERIAL
UPDATE chat.user_log SET owner_epoch = :mine, rev = :r
  WHERE user_id = :u IF owner_epoch = :seen AND rev = :seen_rev;
```

For a new user `:seen` and `:seen_rev` are null and `:r` is 0; otherwise `:r` stays `:seen_rev`.

With `CHAT_JOURNAL` the claim raises `log_seq` in the same step, so that plain writes have numbers:

```sql
UPDATE chat.user_log SET owner_epoch = :mine, rev = :r, log_seq = :seen_seq + 1000
  WHERE user_id = :u IF owner_epoch = :seen AND rev = :seen_rev AND log_seq = :seen_seq;   -- null before the first one
```

Only if this very statement says that it was applied are these 1,000 numbers new. Such a claim does not change `rev`, so with `CHAT_JOURNAL` each batch has the condition `log_seq = :known` too: a batch from before the claim that comes late would take a number that another entry has.

Checked on Cassandra 5.0.9: the claim from null, a save, several new ids in one batch, a refused duplicate, a refused write with an old `rev`, a refused write with an old epoch, a range delete inside a conditional batch, static columns after all rows are gone, and reuse of an expired id.

### 1.2 `task_hints`

Finds users that may have unfinished tasks after a crash, without scanning every partition.

```sql
CREATE TABLE chat.task_hints (
  slot    int,       -- 0..4095, see LLD section 3
  user_id uuid,
  epoch   bigint,    -- master that wrote the hint
  PRIMARY KEY ((slot), user_id, epoch)
);
```

Plain writes at `LOCAL_QUORUM`. A hint is written **before** the batch that adds the first task. A master deletes hints only with its own epoch or lower. A hint without tasks is harmless.

### 1.3 `user_entries`, `entry_ids`, `plain_tasks`, `finished_tasks`, `receipt_progress`

A conditional batch costs four round trips between the replicas, a plain write one. These tables take what is safe without a condition. They are used only with the settings `CHAT_SPLIT_*` and `CHAT_JOURNAL`, which are off by default. This section is about `CHAT_SPLIT_*`; 1.4 says what `CHAT_JOURNAL` adds, and [journal.md](../lld/journal.md) why.

```sql
CREATE TABLE chat.user_entries (      -- entries of the log that need no condition: ticks; 1.4: all but what a user sends
  user_id uuid, seq bigint, body blob,       -- LogEntry
  PRIMARY KEY ((user_id), seq));
CREATE TABLE chat.entry_ids (         -- only 1.4: where the entry with an id is
  user_id uuid, entry_id text, body blob,    -- IdRow
  PRIMARY KEY ((user_id), entry_id));
CREATE TABLE chat.plain_tasks (       -- only 1.4: tasks that a plain write has made
  user_id uuid, task_key text, body blob,    -- TaskRow; keys as in user_log
  PRIMARY KEY ((user_id), task_key));
CREATE TABLE chat.finished_tasks (    -- all tasks of this kind up to this seq are finished
  user_id uuid, work text, up_to bigint,     -- 'copy' | 'receipts' | 'media_link' | 'push'; more in 1.4
  PRIMARY KEY ((user_id), work));
CREATE TABLE chat.receipt_progress (  -- the device has everything up to this seq
  user_id uuid, device_id text, up_to bigint,
  PRIMARY KEY ((user_id), device_id));
```

| Table | Timestamp of a write | TTL | Rows of a user |
|---|---|---|---|
| `user_entries` | the clock; a delete: the clock and 1 day | 30 days; a message that comes late: what is left of 30 days since it was sent | one for each entry that a device has not confirmed; deleted by range |
| `entry_ids` | the clock | 60 days | one for each entry in `user_entries` except ticks and "read on another device" |
| `plain_tasks` | the clock; a delete: the clock and 1 day | none | unfinished tasks; deleted by range |
| `finished_tasks` | the `up_to` | none | at most 8 |
| `receipt_progress` | the `up_to` | 60 days, longer than the ticks | one for each device |

All writes for a user at one moment go into one `UNLOGGED` batch. The tables have the same partition key, so for Cassandra this is one write, and its limit for the size of a batch (50 KB) does not count. `LOCAL_QUORUM`. After an error it can be repeated: the timestamps stay the same.

```sql
BEGIN UNLOGGED BATCH
  INSERT INTO chat.user_entries (user_id, seq, body) VALUES (:u, :seq, :b) USING TTL 2592000 AND TIMESTAMP :now;
  INSERT INTO chat.finished_tasks (user_id, work, up_to) VALUES (:u, :work, :n) USING TIMESTAMP :n;
  INSERT INTO chat.receipt_progress (user_id, device_id, up_to) VALUES (:u, :d, :n) USING TTL 5184000 AND TIMESTAMP :n;
  DELETE FROM chat.user_entries USING TIMESTAMP :now_and_1_day WHERE user_id = :u AND seq <= :n;
APPLY BATCH;
```

Rules:

- **The database does not refuse an old master here.** So only facts that stay true go in: a tick never changes, and the other numbers only grow. The timestamp of such a number is the number itself, so the highest one stays, in whatever order the writes arrive. A delete is dated 1 day ahead, so it also covers what an old master writes later; no `seq` is used twice.
- **Numbers for ticks.** Each conditional batch keeps `log_seq` 500 to 1,000 ahead. A plain tick takes one of these numbers. A new master starts above `log_seq`, so it never gives out a number twice.
- **After ticks are saved, and before the caller gets its answer, the master asks ZooKeeper whether it still is the master.** The question begins after the write was confirmed. It is a transaction that checks the version of `/chat/epoch`. A new master first takes a number there, then claims the user, then reads. So if nobody had taken one for this shard, the next master finds the ticks. If somebody had, or if ZooKeeper does not answer, the caller gets an error, this master reads the log again, and Kafka's consumer gives the ticks to whoever is the master then. A device can get such ticks twice, with one `entry_id`. All ticks that wait on a server share one question, for all its shards, with a pause of 5 ms between two.
- **These tables are read after the claim**, at the same time as `user_log`. A server that was a slave reads them too: its copy of the log does not have what plain writes have saved.
- **A master does not claim a user of another shard.** After a change of the ring, actors of users that have moved still run for a moment, and their shard has a new number already. ZooKeeper would confirm that number, although the other shard's master has read the log. Such an actor stops instead. This rule holds with `CHAT_SPLIT_RECEIPTS` or `CHAT_FIX_CONFIRM_SKIPS`.
- **Plain writes run beside conditional batches, one at a time for each user.** Until a tick has its result, no device gets anything with its number or a higher one: an ack would confirm the tick, too. A conditional batch that is saved meanwhile takes the ticks along with new numbers. Then they exist twice with one `entry_id`, and the app skips the second one. After a conditional batch with an unknown result, the log is read again only when the plain write has its result.
- **A task counts as finished only if all earlier ones of its kind are.** The number would name them too. The rows go away with the user's next conditional batch. They have the text of messages, so if there is none within 5 minutes, or if the actor stops because it is idle, they get a batch of their own. When the server stops, the next master does it. The user's hint stays until then.
- **After a conditional batch whose result is not known, the next batch is written even if it is empty.** It keeps the unknown one out, or collides with it. Without plain writes the batch that deletes finished tasks did this by the way.
- Never write or delete here with a normal timestamp: it can hide what the service writes afterwards. Only the deletion of an account hides everything, on purpose.

**Set the switches before the first message and do not change them.** They are the same on every Chat server. A server that does not read these tables misses the ticks that wait there and sends finished tasks again. The service does not check this.

### 1.4 What `CHAT_JOURNAL` adds

Only what a user sends, changes of his devices, profile and blocks, and deleted chats and accounts are conditional batches then. Copies, acks, reads and ticks are plain writes. All of 1.3 stays true.

| Table | With `CHAT_JOURNAL` |
|---|---|
| `user_entries` | also copies, own messages for the other devices, "read on another device", group changes, missed calls, muted chats. A message older than 30 days is refused: it is not saved |
| `entry_ids` | one row for each of them except ticks and "read on another device". It is written later than the entry, when it is certain that the entry counts. So whoever finds an id here knows that the entry is real |
| `plain_tasks` | notifications of copies and missed calls, and ticks for read messages |
| `finished_tasks` | four more kinds of `work`, see below |

| `work` | `up_to` |
|---|---|
| `delivered` | seq: the senders of all entries up to here have their double ticks. These ticks are never saved as tasks: after a crash they are made again from the entries above this number |
| `ids` | seq: all entries up to here have their row in `entry_ids`, and nothing of a failed write is left. Both were saved by earlier writes, never by the one that says so: that one can be on a single replica |
| `real` | seq: the highest entry that counted when the write began |
| `complete` | a time in ms: everything that came into the log until then was confirmed by some device, or is in the row `*` of `HiddenRow`. It may be too low, never too high |

**Which rows count.** A write that seemed to fail can still have left rows, or leave them later. Nobody was told about them, and their content comes again with other numbers. So each entry names the real one before it (`LogEntry.prev_seq`, also in `user_log`). A row between the two does not count. Only a load decides this, and only from the top down: a page from the middle does not show it. A load therefore reads all rows above `ids`, however many there are, in one query, because a write without an answer can be on one replica only and another query could miss a part of it. It reads `finished_tasks` before `user_entries`: an old master can raise `ids` and delete such rows in one write, meanwhile.

**Who deletes what.** Only the master of the user, always by range, dated 1 day ahead:

| Rows | When |
|---|---|
| `user_entries` and `msg` in `user_log` | up to a number that all devices have, whose double ticks are told, and up to which all ids are saved and nothing of a failed write is left, once all this was saved and after that ZooKeeper has said that this server still is the master, or a conditional batch was saved |
| numbers that a failed write has used, in `user_entries` | once a real entry above them is saved |
| `plain_tasks` and `task` in `user_log` | up to the last finished task before the first unfinished one |
| all five tables | when the account is deleted, before the batch that empties `user_log` |

The deletes in `user_log` are the only writes there without a condition. They cannot hide anything new, whatever the clocks say: they cover only `msg` and `task` rows with old numbers, and no number is used twice. `id`, `dev`, `last` and `hid` rows and the static columns are never touched like this.

```sql
DELETE FROM chat.user_log USING TIMESTAMP :now_and_1_day WHERE user_id = :u AND kind = 'msg' AND sort_key <= :seq;
```

Rules:

- **Never write or delete a row by hand**, in none of these tables. A normal timestamp loses against the deletes or hides what comes later, and a missing row can make a wrong one count.
- A plain write has at most 100 entries or 256 KB, a conditional batch at most 512 KB.
- A query looks for at most 100 ids.
- **Every node needs a `nodetool repair` at least once in 10 days** (`gc_grace_seconds`). Otherwise a node that has missed a delete can bring the rows back.

Checked on one node of Cassandra 5.0.9: a plain write of 400 KB over all tables; a conditional batch of 500 KB with 100 messages; plain deletes between conditional batches, with `IF NOT EXISTS` afterwards; and that 10,000 deletes of a user leave one marker: his load takes a few ms longer until the memtable is flushed.

---

### 1.5 What `CHAT_GROUP_LOG` adds

`off` writes none of it. The [journal](../lld/journal.md#one-log-for-each-group) explains the rules.

| Table | Key | |
|---|---|---|
| `group_messages` | `(group_id, bucket), seq` | the messages of a group, once. `bucket` is `seq >> 12`. A row lives 30 days, whoever has confirmed it. `prev_seq` in the body says [which rows count](#14-what-chat_journal-adds) |
| `group_progress` | `(user_id), key` | how far a member is in a group, `up_to`. `key` is `<name>/<group id>` |

| Name in `group_progress` | |
|---|---|
| `start` | nothing up to here is for him |
| a device id | the device has everything up to here |
| `told` | the senders have their double ticks up to here |
| `pushed` | no notification up to here is needed any more |
| `cleared` | he deleted the chat with everything that was saved until then, in ms |

The timestamp of a row in `group_progress` is its number and one, so an older number never wins. The ids and finished tasks of a group's log are in the tables of 1.3 under the id of the group.

## 2. PostgreSQL: common parts

Types: ids are `uuid`, times are `timestamptz`, enums are `text` with a `CHECK`.

`user_db`, `group_db` and `media_db` each have an outbox:

```sql
CREATE TABLE outbox (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id   uuid        NOT NULL UNIQUE,
  topic      text        NOT NULL,
  key        text        NOT NULL,
  payload    bytea       NOT NULL,
  headers    jsonb       NOT NULL DEFAULT '{}',   -- trace context
  created_at timestamptz NOT NULL
);
```

One relay per database (advisory lock) reads in `id` order, sends to Kafka and deletes. Events for one user or group stay in order, because the row lock on that user or group is taken before the outbox row is written.

---

## 3. `user_db`

```sql
CREATE TABLE users (
  id                 uuid PRIMARY KEY,
  state              text NOT NULL CHECK (state IN ('active','deleted')),
  display_name       text NOT NULL DEFAULT '',
  about              text NOT NULL DEFAULT '',
  avatar_file_id     uuid,
  acl_version        bigint NOT NULL DEFAULT 1,   -- grows with each block, unblock, deletion
  acl_synced_version bigint NOT NULL DEFAULT 0,   -- last version written to Redis
  created_at         timestamptz NOT NULL,
  deleted_at         timestamptz
);
CREATE INDEX users_acl_unsynced ON users (id) WHERE acl_synced_version < acl_version;

-- Separate table so that it can be split by number later. One account per number.
CREATE TABLE phone_numbers (
  phone   text PRIMARY KEY,                       -- E.164
  user_id uuid NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE devices (
  id             uuid PRIMARY KEY,
  user_id        uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  kind           text NOT NULL CHECK (kind IN ('phone','web')),
  state          text NOT NULL CHECK (state IN ('pending','active','logged_out','removed')),
  incoming       boolean NOT NULL DEFAULT false,  -- new phone still copying chats
  name           text NOT NULL,
  install_id     uuid,                            -- phones
  challenge_id   uuid UNIQUE,                     -- login that made it: makes verify repeatable
  link_id        uuid UNIQUE,                     -- link session that made it
  created_at     timestamptz NOT NULL,
  last_active_at timestamptz NOT NULL,
  removed_at     timestamptz
);
CREATE INDEX devices_by_user ON devices (user_id) WHERE state <> 'removed';
CREATE UNIQUE INDEX one_phone ON devices (user_id)
  WHERE kind = 'phone' AND state = 'active' AND NOT incoming;
CREATE UNIQUE INDEX one_incoming_phone ON devices (user_id)
  WHERE kind = 'phone' AND state IN ('pending','active') AND incoming;

CREATE TABLE sessions (                           -- one per device
  device_id  uuid PRIMARY KEY REFERENCES devices(id) ON DELETE CASCADE,
  salt       bytea  NOT NULL,                     -- random; goes into the refresh token's HMAC
  generation bigint NOT NULL,                     -- number of the current refresh token
  rotated_at timestamptz NOT NULL,
  expires_at timestamptz                          -- null for phones
);

CREATE TABLE otp_challenges (
  id          uuid PRIMARY KEY,
  phone       text NOT NULL,
  install_id  uuid NOT NULL,
  purpose     text NOT NULL CHECK (purpose IN ('login','delete_account')),
  code_hash   bytea,                              -- HMAC-SHA256(pepper, id || code); null while only the SMS provider knows the code
  wrong_tries int NOT NULL DEFAULT 0,
  created_at  timestamptz NOT NULL,
  expires_at  timestamptz NOT NULL,
  used_at     timestamptz
);
CREATE INDEX otp_by_phone ON otp_challenges (phone, created_at);   -- 3 an hour

CREATE TABLE install_waits (                      -- the device that guesses waits
  install_id    uuid PRIMARY KEY,
  failed_rounds int NOT NULL,
  wait_until    timestamptz NOT NULL
);

CREATE TABLE blocks (
  user_id    uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  blocked_id uuid NOT NULL,                       -- no FK: users may live in another partition
  created_at timestamptz NOT NULL,
  PRIMARY KEY (user_id, blocked_id)
);

CREATE TABLE contact_checks (
  user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  day     date NOT NULL,
  checked int  NOT NULL,
  PRIMARY KEY (user_id, day)
);
```

Deleting an account keeps the `users` row with `state = 'deleted'` and empty profile fields, and deletes the rest. The OTP tables are cleaned after 24 hours, `install_waits` after 30 quiet days.

---

## 4. `group_db`

```sql
CREATE TABLE groups (
  id                 uuid PRIMARY KEY,
  name               text NOT NULL,
  description        text NOT NULL DEFAULT '',
  send_policy        text NOT NULL DEFAULT 'all'    CHECK (send_policy IN ('all','admins')),
  edit_info_policy   text NOT NULL DEFAULT 'all'    CHECK (edit_info_policy IN ('all','admins')),
  add_members_policy text NOT NULL DEFAULT 'admins' CHECK (add_members_policy IN ('all','admins')),
  version            bigint NOT NULL DEFAULT 1,
  acl_synced_version bigint NOT NULL DEFAULT 0,
  member_count       int NOT NULL CHECK (member_count BETWEEN 0 AND 1024),
  created_by         uuid NOT NULL,
  request_id         uuid NOT NULL,                 -- Idempotency-Key
  created_at         timestamptz NOT NULL,
  deleted_at         timestamptz,
  UNIQUE (created_by, request_id)
);
CREATE INDEX groups_acl_unsynced ON groups (id) WHERE acl_synced_version < version;

CREATE TABLE members (
  group_id  uuid NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  user_id   uuid NOT NULL,
  role      text NOT NULL CHECK (role IN ('member','admin')),
  joined_at timestamptz NOT NULL,
  joined_version bigint NOT NULL DEFAULT 0,   -- the version of the group with which he joined; 0: not known
  PRIMARY KEY (group_id, user_id)
);
CREATE INDEX members_by_user ON members (user_id, group_id);   -- "my groups", account deletion

-- Who was a member, from when to when. Chat asks (GetStays) which waiting messages are
-- still for a member who left. Needed as long as messages live, 30 days.
CREATE TABLE former_members (
  group_id       uuid NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  user_id        uuid NOT NULL,
  joined_version bigint NOT NULL,             -- 0: not known
  joined_at      timestamptz NOT NULL,
  left_version   bigint NOT NULL,             -- the first version without him
  left_at        timestamptz NOT NULL,
  PRIMARY KEY (group_id, user_id, left_version)
);
```

Every change locks the `groups` row (`SELECT ... FOR UPDATE`), changes members, `member_count` and `version`, and writes the outbox row in one transaction.

---

## 5. `media_db`

```sql
CREATE TABLE files (
  id              uuid PRIMARY KEY,        -- UUIDv4: knowing it is the permission to download
  owner_id        uuid NOT NULL,
  kind            text NOT NULL CHECK (kind IN ('photo','video','voice','document','avatar')),
  size_bytes      bigint NOT NULL CHECK (size_bytes > 0),
  part_size       int NOT NULL,
  state           text NOT NULL CHECK (state IN ('uploading','ready','deleted')),
  s3_upload_id    text,                    -- of a deleted file: not null until storage has deleted the object
  request_id      uuid NOT NULL,           -- Idempotency-Key
  last_sent_at    timestamptz NOT NULL,    -- starts at creation
  unlinked_at     timestamptz,             -- when the last link went
  pinned          boolean NOT NULL DEFAULT false,  -- profile photo in use: never expires
  created_at      timestamptz NOT NULL,
  UNIQUE (owner_id, request_id)
);
CREATE INDEX files_by_age ON files (last_sent_at) WHERE state <> 'deleted' AND NOT pinned;
CREATE INDEX files_unlinked ON files (unlinked_at) WHERE unlinked_at IS NOT NULL AND state = 'ready';
CREATE INDEX files_unfinished ON files (created_at) WHERE state = 'uploading';
CREATE INDEX files_to_erase ON files (id) WHERE state = 'deleted' AND s3_upload_id IS NOT NULL;

CREATE TABLE file_links (
  message_id uuid PRIMARY KEY,
  file_id    uuid REFERENCES files(id) ON DELETE CASCADE,   -- null: removed before it was added
  removed_at timestamptz,
  created_at timestamptz NOT NULL
);
CREATE INDEX links_by_file ON file_links (file_id) WHERE removed_at IS NULL;
CREATE INDEX links_without_file ON file_links (created_at) WHERE file_id IS NULL;

CREATE TABLE transfers (
  id             uuid PRIMARY KEY,
  user_id        uuid NOT NULL,
  from_device_id uuid,                      -- null until the old phone claims it
  to_device_id   uuid NOT NULL,
  to_kind        text NOT NULL CHECK (to_kind IN ('phone','web')),
  claim_hash     bytea,                     -- phone to phone: SHA-256 of the QR secret
  claim_expires_at timestamptz,
  state          text NOT NULL CHECK (state IN ('waiting','running','uploaded','closed')),
  outcome        text CHECK (outcome IN ('finished','skipped','expired')),
  last_active_at timestamptz NOT NULL,
  created_at     timestamptz NOT NULL
);
CREATE UNIQUE INDEX one_open_transfer ON transfers (to_device_id) WHERE state <> 'closed';
CREATE INDEX transfers_by_user ON transfers (user_id);
CREATE INDEX transfers_open ON transfers (last_active_at) WHERE state <> 'closed';

CREATE TABLE transfer_parts (
  transfer_id uuid NOT NULL REFERENCES transfers(id) ON DELETE CASCADE,
  part        int  NOT NULL,                -- 1, 2, 3 ...; newest chats first
  size_bytes  bigint NOT NULL,
  state       text NOT NULL CHECK (state IN ('uploading','ready','saved')),
  PRIMARY KEY (transfer_id, part)
);
CREATE INDEX parts_waiting ON transfer_parts (transfer_id) WHERE state <> 'saved';

CREATE TABLE reupload_requests (
  id           uuid PRIMARY KEY,
  user_id      uuid NOT NULL,
  to_device_id uuid NOT NULL,
  file_id      uuid NOT NULL,
  message_id   uuid NOT NULL,
  new_file_id  uuid,                        -- all zeros: the phone no longer has the file
  created_at   timestamptz NOT NULL          -- removed after 1 day
);
CREATE INDEX requests_by_user ON reupload_requests (user_id);
CREATE INDEX requests_by_age ON reupload_requests (created_at);
```

Bucket `media`: `f/<file id>`. Bucket `transfer`: `t/<transfer id>/<part>`, with a lifecycle rule that deletes objects after 8 days as a safety net.

---

## 6. `notification_db`

```sql
CREATE TABLE push_tokens (
  device_id  uuid PRIMARY KEY,
  user_id    uuid NOT NULL,
  platform   text NOT NULL CHECK (platform IN ('android','ios')),
  token      text NOT NULL,
  voip_token text,                           -- iPhone calls
  hide_text  boolean NOT NULL DEFAULT false,
  updated_at timestamptz NOT NULL
);
CREATE INDEX push_tokens_by_user ON push_tokens (user_id);
CREATE UNIQUE INDEX push_tokens_token ON push_tokens (platform, token);

CREATE TABLE mutes (
  user_id     uuid NOT NULL,
  chat_kind   text NOT NULL CHECK (chat_kind IN ('direct','group')),
  chat_id     uuid NOT NULL,
  muted_until timestamptz NOT NULL,          -- 'infinity' for always
  version     bigint NOT NULL,
  synced_version bigint NOT NULL DEFAULT 0,  -- last version sent to Chat
  PRIMARY KEY (user_id, chat_kind, chat_id)
);
CREATE INDEX mutes_unsynced ON mutes (user_id) WHERE synced_version < version;

-- Devices that logged out or were removed, and deleted users. Their access tokens
-- can live a little longer, but must not save a push token.
CREATE TABLE removed_logins (
  id         uuid PRIMARY KEY,               -- a device or a user
  removed_at timestamptz NOT NULL            -- when the event was handled
);
CREATE INDEX removed_logins_by_time ON removed_logins (removed_at);
```

An unmute sets `muted_until` to now, so that the change can still be sent to the other devices.

Rows of `removed_logins` are deleted after 2 hours: the longest life of an access token (1 hour) and 1 hour of margin.
