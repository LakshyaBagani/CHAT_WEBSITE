-- docs/contracts/storage.md explains these tables. They are written without a
-- condition, so an old master can write to them too, and late. Every write has a
-- timestamp of its own:
--   a row           the clock of the writer
--   a delete        the clock and one day more, so that it also covers what comes
--                   later; no seq and no key is ever used twice
--   up_to           the number itself: whatever the order, the highest one stays
-- Never write or delete a single row by hand here: a normal timestamp can hide
-- what the service writes afterwards.

-- Entries of the user's log that need no condition: ticks, and with the journal
-- everything but what a user sends.
CREATE TABLE IF NOT EXISTS user_entries (
  user_id uuid,
  seq     bigint,
  body    blob,
  PRIMARY KEY ((user_id), seq)
) WITH CLUSTERING ORDER BY (seq ASC)
  AND compaction = {'class': 'LeveledCompactionStrategy'};

-- Where the entry with an id is, for entries of user_entries. It is written after
-- the entry, once it is sure that the entry counts.
CREATE TABLE IF NOT EXISTS entry_ids (
  user_id  uuid,
  entry_id text,
  body     blob,
  PRIMARY KEY ((user_id), entry_id)
) WITH compaction = {'class': 'LeveledCompactionStrategy'};

-- Unfinished work that a plain write has made. The keys are like those of the
-- tasks in user_log.
CREATE TABLE IF NOT EXISTS plain_tasks (
  user_id  uuid,
  task_key text,
  body     blob,
  PRIMARY KEY ((user_id), task_key)
) WITH CLUSTERING ORDER BY (task_key ASC)
  AND compaction = {'class': 'LeveledCompactionStrategy'};

-- The work of a kind is finished up to this number: a seq, or a time in ms.
CREATE TABLE IF NOT EXISTS finished_tasks (
  user_id uuid,
  work    text,
  up_to   bigint,
  PRIMARY KEY ((user_id), work)
) WITH compaction = {'class': 'LeveledCompactionStrategy'};

-- The device has all entries of its user's log up to this seq.
CREATE TABLE IF NOT EXISTS receipt_progress (
  user_id   uuid,
  device_id text,
  up_to     bigint,
  PRIMARY KEY ((user_id), device_id)
) WITH compaction = {'class': 'LeveledCompactionStrategy'};
