# Storage contract

Apache BookKeeper holds chat data and belongs to Chat only. PostgreSQL holds one database per service: `user_db`, `group_db`, `media_db`, `notification_db`. No service reads another's data. Presence, Call and Connection keep their data in Redis only, see [redis.md](redis.md).

PostgreSQL migrations are numbered SQL files in `services/<name>/migrations`, run before the new code starts. Chat has no migrations.

---

## 1. BookKeeper: the logs of Chat

BookKeeper is a store of **ledgers**: files that are only added to, each on several servers (**bookies**). Chat reaches it through the **bridge**, a small Java program with the official client ([source](../../services/chat/bridge)). The bridge has no rules of its own. Everything below is in the Go package `services/chat/internal/bkstore`.

Each shard has one **range**: a row of ledgers, and a node in ZooKeeper that names them, the **manifest**. All users of the shard are in the range of the shard.

### 1.1 When something is saved

Each entry goes to 3 of the bookies and is confirmed when 2 of them have it **on the disk** (`journalSyncData=true`, the default; [bookie.conf](../../deploy/bookkeeper/bookie.conf) must not turn it off). Production needs at least 4 bookies: with one away, new ledgers still find 3.

Chat changes its memory, and answers, only after this confirmation. So "sent" means: on the disks of 2 bookies.

### 1.2 Changes

A ledger holds **records** ([records.proto](../../services/chat/internal/bkstore/bkpb/records.proto)). A record has changes of one or more users, in order, with numbers without a gap. It is applied completely or not at all. Changes that wait together share a record. Whoever applies all records in order gets the same state.

| Change | What it does |
|---|---|
| `claim` | the master of this epoch takes the user, and can set the next 1,000 `seq` aside |
| `write` | a conditional batch: checked against the state in memory before it is written |
| `plain` | copies, acks, ticks, ids and finished tasks; they need no condition |
| `hint`, `unhint` | this user has open work; it is done |
| `drop` | the account is gone: everything that plain changes have saved goes |

The texts are in the record only once (`contents`), and rows name them by a hash of message id and data.

### 1.3 The state of a user

| Kind | Key | Body ([storage.proto](../../proto/chat/v1/storage.proto)) | Stays |
|---|---|---|---|
| `msg` | `seq`, 16 hex digits | `LogEntry`: what he sent and other batches | until all devices have it, at most 30 days |
| `entry` | `seq`, 16 hex digits | `LogEntry`: copies, ticks, "read on another device", group changes, missed calls | the same |
| `id`, `plain_id` | message id or entry id | `IdRow`: stops duplicates | 60 days |
| `last` | `<d or g>:<chat id>:<device id>` | `LastRow`: the last id of a device in a chat, for the order | always |
| `task`, `plain_task` | `<seq, 16 hex digits>:<n, 2 digits>` | `TaskRow`: work that is not finished, with the trace headers of its request | until it is done |
| `dev` | device id | `DeviceRow` | always; 60 days once it is removed |
| `hid` | the sender, or `*` for all | `HiddenRow`: messages that no device ever got, so that no tick covers them (`except` in the [WebSocket contract](websocket.md#4-the-log)) | always |

And these numbers, which only grow: `owner_epoch`, `rev`, `log_seq` (the last one that is set aside), `last_saved_at_ms`, `delivered_seq`, `deleted`, `devices_checked_at_ms`; for each device what it has confirmed; and for each kind of work up to where it is finished:

| Work | Number |
|---|---|
| `copy`, `receipts`, `media_link`, `push` | all tasks of this kind up to this `seq` are finished |
| `delivered` | the senders of all entries up to here have their double ticks. These ticks are never saved as tasks: after a crash they are made again from the entries above this number |
| `ids` | all entries up to here have their `plain_id`, and nothing of a failed write is left |
| `real` | the highest entry that counted when the write began |
| `complete` | a time in ms: everything that came into the log until then was confirmed by some device, or is in the row `*` of `HiddenRow`. It may be too low, never too high |

A message goes 30 days after it was accepted, even if its row was written again later. An expired `id` counts as not there.

### 1.4 One writer

| Against | What stops it |
|---|---|
| Two masters | The epoch from ZooKeeper (`/chat/epoch`). A call with an older one than the range has seen is refused |
| An old master that wakes up | Who opens a range **fences** its last ledger: BookKeeper then refuses every later entry of the old writer, also one that is on its way. Then it changes the manifest, only if nobody else has |
| A master that comes back | Its server can still have the state from its last time, and nobody has told it that there was another one: BookKeeper tells only a writer. So a call names the epoch, and for a higher one the server looks at the manifest first. The same generation: nobody else was there, and it goes on. Another one: it reads everything again. No answer: an error |
| An answer that never came | The writer stops, and the range is opened again. The next reader finds the last entry with a quorum: then it counts for everybody, or for nobody. The message id decides if it comes again |
| A batch that was made from old facts | `write` is refused if epoch or `rev` are not what the state has |

### 1.5 Checkpoints and deletes

A **checkpoint** is a ledger with the whole state at one change, and a last entry with the totals. The manifest names it only after it was closed and the last entry is saved. A new master reads the checkpoint and then the ledgers after it. This may take minutes: it ends, and begins again, only after a minute without a new entry. Every 10 seconds the log of the server has a line, `bookkeeper: a range is being opened`, with what was read, what was found and the speed.

A server that has lost a shard drops its state about 10 seconds later, when it looks at the manifest. Until then it can still answer reads from it.

- A ledger ends after 256 MB or 1 hour. A checkpoint is made after 256 MB or 6 hours.
- On AWS the next checkpoint is made when the log is as long as the last one (`BK_CHECKPOINT_RATIO` 1), and it is written 1.25 times as fast as the log grows (`BK_COPY_FOLLOW`), at most at 4 MB a second. So it is ready after about 80% of that time, and the disks have an even load instead of bursts when several shards write one together. The price: a new master reads a longer log.
- Before the manifest names a checkpoint, it is read again and compared, at 16 MB a second (`BK_CHECK_RATE`), so that the disk keeps time for messages. A new master reads at full speed.
- A ledger is deleted only if the manifest does not need it any more: its changes are in the checkpoint, and no row needs a text from it. A ledger of which less than a quarter is needed is emptied first: the next checkpoint takes its texts along.
- The manifest first says that a ledger is doomed, and then it is deleted. After a crash between the two, the next master deletes it.
- A delivered message leaves the state at once, but its bytes stay on the disks until its ledger goes.

### 1.6 The index

With `BK_INDEX_DIR` the rows are on the local disk of the Chat server and not in its memory. This index is a copy. It is made again from the ledgers at each start, and nothing depends on it after a crash. A range that was made with the index can be opened only with it, and the other way round.

### 1.7 Names in ZooKeeper

| Path | |
|---|---|
| `/chat/...` | ring, candidates, masters and epochs of Chat, see [LLD section 3](../LLD.md) |
| `/<BK_NAMESPACE>/shard-list` | the list of shards that the data was made with |
| `/<BK_NAMESPACE>/ranges/<shard>` | the manifest of a range |
| `/ledgers/...`, `/bookkeeper` | of BookKeeper itself |

Each ledger has the labels `namespace`, `range`, `generation` (how often the range was opened) and `use` (`log` or `checkpoint`).

**The list of shards cannot change.** A user belongs to a shard by the hash of his id, and his log is only in the ledgers of this shard. With another list, people would get an empty log on another shard. So `chat ring init` and each server refuse a list that is not the one of the data.

Rules:

- **Never delete a ledger or a node by hand**, and never format the bookies of a cluster that has data.
- **The data in ZooKeeper and in BookKeeper belong together.** Without ZooKeeper the ledgers are still on the disks, but nobody knows which ones belong to a range.
- Another `BK_NAMESPACE` means other data, which is empty at first.

---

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
