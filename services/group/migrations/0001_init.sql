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

CREATE TABLE groups (
  id                 uuid PRIMARY KEY,
  name               text NOT NULL,
  description        text NOT NULL DEFAULT '',
  send_policy        text NOT NULL DEFAULT 'all'    CHECK (send_policy IN ('all','admins')),
  edit_info_policy   text NOT NULL DEFAULT 'all'    CHECK (edit_info_policy IN ('all','admins')),
  add_members_policy text NOT NULL DEFAULT 'admins' CHECK (add_members_policy IN ('all','admins')),
  version            bigint NOT NULL DEFAULT 1,     -- grows with each change
  acl_synced_version bigint NOT NULL DEFAULT 0,     -- last version written to Redis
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

-- +goose Down
DROP TABLE members, groups, outbox;
