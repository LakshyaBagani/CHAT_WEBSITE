-- +goose Up
-- The version of the group with which a member joined. 0: from before this column.
ALTER TABLE members ADD COLUMN joined_version bigint NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE members DROP COLUMN joined_version;
