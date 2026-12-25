-- +goose Up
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

-- +goose Down
DROP TABLE removed_logins, mutes, push_tokens;
