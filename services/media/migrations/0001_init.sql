-- +goose Up
CREATE TABLE outbox (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id   uuid        NOT NULL UNIQUE,
  topic      text        NOT NULL,
  key        text        NOT NULL,
  payload    bytea       NOT NULL,
  headers    jsonb       NOT NULL DEFAULT '{}',   -- trace context
  created_at timestamptz NOT NULL
);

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
