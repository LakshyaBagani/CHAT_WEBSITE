-- docs/contracts/storage.md explains both tables. The keyspace is made by
-- deploy/, and the program connects to it.

CREATE TABLE IF NOT EXISTS user_log (
  user_id          uuid,
  kind             text,
  sort_key         text,
  owner_epoch      bigint  static,
  rev              bigint  static,
  log_seq          bigint  static,
  last_saved_at_ms bigint  static,
  delivered_seq    bigint  static,
  deleted          boolean static,
  devices_checked_at_ms bigint static,
  body             blob,
  PRIMARY KEY ((user_id), kind, sort_key)
) WITH CLUSTERING ORDER BY (kind ASC, sort_key ASC)
  AND compaction = {'class': 'LeveledCompactionStrategy'};

CREATE TABLE IF NOT EXISTS task_hints (
  slot    int,
  user_id uuid,
  epoch   bigint,
  PRIMARY KEY ((slot), user_id, epoch)
);
