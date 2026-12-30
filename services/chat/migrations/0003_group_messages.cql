-- One log for each group, instead of a copy for each member. Only CHAT_GROUP_LOG
-- writes it. The rows about it, like the ids and the numbers of finished work, are in
-- the other tables under the id of the group. The rules of 0002 about timestamps
-- count here too.

-- bucket is seq >> 12, so a partition has at most 4,096 messages. A row lives as long
-- as a message, 30 days, whoever has confirmed it.
CREATE TABLE IF NOT EXISTS group_messages (
  group_id uuid,
  bucket   bigint,
  seq      bigint,
  body     blob,
  PRIMARY KEY ((group_id, bucket), seq)
) WITH CLUSTERING ORDER BY (seq DESC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': '1'};
