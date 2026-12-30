-- How far a member is in the logs of his groups. Only CHAT_GROUP_LOG=full writes it.
-- It is not receipt_progress: servers without that switch take the numbers there for
-- seqs of the user's own log.

-- key is <name>/<group id>. up_to is a seq of the group's log, or a time for cleared:
--   start      nothing up to here is for him
--   <device>   the device has everything up to here
--   told       the senders have their double ticks up to here
--   pushed     no notification up to here is needed any more
--   cleared    he deleted the chat, with everything that was saved until then (ms)
-- The timestamp of a row is its number and one: the highest one stays, and also 0 can be
-- saved. A row has no end: without start, a message that waits would not be found.
CREATE TABLE IF NOT EXISTS group_progress (
  user_id uuid,
  key     text,
  up_to   bigint,
  PRIMARY KEY ((user_id), key)
) WITH compaction = {'class': 'LeveledCompactionStrategy'};
