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
  kind             text,      -- 'dev' | 'id' | 'last' | 'msg' | 'task'
  sort_key         text,
  owner_epoch      bigint  static,  -- number of the master that owns this user
  rev              bigint  static,  -- grows by 1 with every batch
  log_seq          bigint  static,  -- last seq given out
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
| `dev` | device id | `DeviceRow` | none; 60 days once REMOVED |

`<d or g>:<chat id>`: `d` and the other person's user id, or `g` and the group id, from the view of the log's owner.

**Every write is one batch of this form.** There are no other writes to this table.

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
- Never mix in an unconditional write to this table: its timestamp would come from another clock.
- The driver must not retry or speculatively repeat these batches. Chat handles unknown results itself ([LLD section 4.5](../LLD.md#45-unknown-results)).

**Claim**, before the first write of a master to a user:

```sql
SELECT owner_epoch, rev, ... FROM chat.user_log WHERE user_id = :u LIMIT 1;  -- at LOCAL_SERIAL
UPDATE chat.user_log SET owner_epoch = :mine, rev = :r
  WHERE user_id = :u IF owner_epoch = :seen AND rev = :seen_rev;
```

For a new user `:seen` and `:seen_rev` are null and `:r` is 0; otherwise `:r` stays `:seen_rev`.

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
  PRIMARY KEY (group_id, user_id)
);
CREATE INDEX members_by_user ON members (user_id, group_id);   -- "my groups", account deletion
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
