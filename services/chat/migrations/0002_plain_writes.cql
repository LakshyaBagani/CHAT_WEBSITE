-- docs/contracts/storage.md explains these tables. They are written without a
-- condition, so an old master can write to them too, and late. Each write has a
-- timestamp of its own, which is the number in it: whatever the order, the
-- highest number stays. Never write or delete a single row by hand here: a
-- normal timestamp hides everything that the service writes afterwards.

-- Ticks that wait for the devices of the user who wrote the messages.
CREATE TABLE IF NOT EXISTS user_receipts (
  user_id uuid,
  seq     bigint,
  body    blob,
  PRIMARY KEY ((user_id), seq)
) WITH CLUSTERING ORDER BY (seq ASC)
  AND compaction = {'class': 'LeveledCompactionStrategy'};

-- The tasks of a kind up to this seq are finished.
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
