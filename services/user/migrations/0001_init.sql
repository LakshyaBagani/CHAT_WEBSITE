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
  code_hash   bytea NOT NULL,                     -- HMAC-SHA256(pepper, id || code)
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

-- +goose Down
DROP TABLE contact_checks, blocks, install_waits, otp_challenges, sessions, devices, phone_numbers, users, outbox;
