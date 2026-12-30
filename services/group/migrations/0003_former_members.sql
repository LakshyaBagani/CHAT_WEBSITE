-- +goose Up
-- Who was a member, from when to when. Chat needs it for a member who left with
-- messages waiting: these are for him, and later ones are not. joined_version is 0 if
-- it is not known. left_version is the first version without him. Rows are needed as
-- long as messages live, 30 days.
CREATE TABLE former_members (
  group_id       uuid        NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  user_id        uuid        NOT NULL,
  joined_version bigint      NOT NULL,
  joined_at      timestamptz NOT NULL,
  left_version   bigint      NOT NULL,
  left_at        timestamptz NOT NULL,
  PRIMARY KEY (group_id, user_id, left_version)
);

-- +goose Down
DROP TABLE former_members;
