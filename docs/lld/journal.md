# The journal: one heavy write for each message

`CHAT_JOURNAL=true` changes how [Chat](chat.md) saves. It is off by default. The tables are in [storage.md](../contracts/storage.md#13-user_entries-entry_ids-plain_tasks-finished_tasks-receipt_progress), the Kafka records in [events.md](../contracts/events.md#consumer-rules).

## Why

Each user has one log in Cassandra. Without the journal every change of a log is a conditional batch: "save this only if I am still the owner and nothing has changed". That is a **heavy write**, because the replicas need four rounds to agree. A **plain write** has no condition and needs one round.

| Heavy + plain writes for one message | Without | With the journal |
|---|---:|---:|
| Direct message, both online | 5 + 0.03 | 1 + 2.27 |
| Group of 10, all online | 34 + 0.37 | 1 + 22.13 |
| Group of 100, all online | 304 + 3.37 | 1 + 211.13 |

Counted in memory, with everything that is cleaned up later. The message itself needs the condition: it stops duplicates, keeps the order and saves the work for others in one step. Its copies, acks and ticks do not.

## Words

- **Entry:** a line in a user's log, with a number (`seq`) that only grows. A message, a tick, "read on another device".
- **Master:** the one Chat server that owns a user's shard now. An **old master** was replaced and may not know it yet.
- **Settled:** the plain write was confirmed by 2 of 3 replicas, *and* ZooKeeper, asked after that, said that nobody has replaced this master.
- **Stray:** a row of a write that failed, or that came too late. Nobody was told about it.

## How it works

A group message. For a direct message the first log is the receiver's, and the copy goes to the sender's other devices.

```mermaid
sequenceDiagram
    participant S as Sender
    participant M as Master of the sender
    participant C as Cassandra
    participant K as Kafka and a worker
    participant R as Master of a member
    participant D as Member's phone
    S->>M: message
    M->>C: HEAVY: message, id, copy task
    M-->>S: single tick
    M->>K: copy task
    K->>R: copy
    R->>C: plain: entry, notification task
    R->>R: ZooKeeper: still the master?
    R-->>K: saved
    R->>D: message
    K-->>M: report: who is left
    D->>R: ack
    R->>C: plain: the phone has everything up to N
    R->>K: double tick
    K->>M: double tick
    M->>C: plain: entry with the tick
    M->>M: ZooKeeper: still the master?
    M->>S: double tick
    K-->>R: report
```

1. **Accept.** The only heavy write. The single tick goes out after it. Messages that wait together share one, so it can be less than 1 for each message.
2. **Plain writes.** One at a time for each user, with all that waits: up to 100 entries or 256 KB, acks (after 200 ms), finished tasks and deletes (after at most 30 s). It is one mutation, because all tables have the user as their key.
3. **Settled.** Only then a caller hears "saved", a device gets the entry, and its tasks begin. One question to ZooKeeper serves all users of a server; there are 5 ms between two. If the write or the answer fails, its numbers are never used again, and the content comes back with new ones.
4. **The chain.** Each entry names the real one before it (`prev_seq`). What lies between the two is a stray. A new master goes from the highest row down and knows which rows count.
5. **Gaps.** The master remembers the numbers of failed writes and leaves them out when it reads old entries. It deletes them once a real entry above them is saved.
6. **Double ticks.** When an ack is saved, the ticks for the newly confirmed entries are made in memory, one task for each sender. Only "all ticks up to N are told" is saved. After a crash the rest is made again from the entries.
7. **Work and reports.** Copies and ticks go to Kafka first. A worker tries once for each user and tells the master who is left. The task ends when nobody is left. Notifications and media links end when Kafka has them.
8. **Direct tries.** The master brings a copy or ticks to the other logs itself, without Kafka, if a worker reports users who are left, if Kafka does not take the record within 2 s, if no report comes within 10 s after the workers have read past it, or if Kafka does not say for 30 s how far they are. Between two tries it waits 0.2 s, doubling up to 30 s.

**Heavy writes that stay:** sending a message, edit, delete or reaction; linking and removing devices; changes of a profile or of blocks; deleting a chat or an account; the daily check of the devices; one claim for each user when a new master loads him, or when it is not known which of his numbers are still free; about one for 1,000 plain entries, for new numbers; and one after some crashes (rule 5).

## Rules that must hold

| | Rule | What goes wrong without it |
|---|---|---|
| 1 | "Saved" is said only for a settled entry | A server is paused, a new master reads the log, the old one wakes up and saves a copy. The new master never sees it. The worker thinks it is done: the message is lost |
| 2 | A number is used once. A claim sets 1,000 aside in its own condition, and every batch also has the condition `log_seq` | A batch without an answer lands after the claim and takes a number that another entry has. The device confirms one and never gets the other |
| 3 | Each entry names the real one before it | A write seems to fail, its copy is saved again as 8, then the old row 7 appears. The log has the message twice |
| 4 | A heavy write takes the open plain jobs along with new numbers | Its entry does not name the plain one that is still on its way. That one is confirmed, but every later master skips it: lost |
| 5 | If a load finds a highest entry that nothing proves, the next write is a batch whose entry names it | The new master says "I have it". The old one, who thinks that its write failed, saves an entry that skips it. The next master believes that entry: lost |
| 6 | The saved number `ids` ("up to here all ids are saved and no stray is left") speaks only of earlier, confirmed writes | A write without an answer is on one replica. One read finds its number, the next one misses its rows. A stray counts, or a message is saved twice |
| 7 | A load reads the finished numbers before the entries, and all entries above `ids` in one query | An old master deletes a stray and raises `ids` between the two reads. The new one has read the stray and now takes it for real |
| 8 | Entries are deleted only up to a number that all devices have, whose double ticks are told, and below which all is clean, as it was before the last "yes" of ZooKeeper or the last batch began | An old master deletes the entry that shows that a row is a stray, while a new one reads. Or it deletes what a device that was just linked still needs |
| 9 | "Ticks told up to N" never jumps over a tick that is still open | The server dies. The next one begins above the open tick, and the sender never gets it |
| 10 | "Tasks finished up to N" waits for the first unfinished one of its kind | The number would name both, and the open one would never be done after a crash |
| 11 | A hint is saved before the first write that leaves work behind | The server dies. Nobody looks at this user until somebody writes to him |
| 12 | A copy names the nearest earlier copy of the same sender and chat that is not finished yet; a log without that one refuses it | Message 2 arrives before 1. The phone confirms 2, and the tick covers 1 as well: a false tick |
| 13 | Never set `read_repair` to `NONE` on these tables. The default is `BLOCKING` | One read finds a row of a half-done write and a later one does not. Rules 5 to 8 count on the opposite |

## Tables

| Table | What the journal keeps there | Written by |
|---|---|---|
| `user_log` | messages that were accepted here, their ids and tasks, devices, owner, numbers | heavy writes; old `msg` and `task` rows are deleted by plain ones |
| `user_entries` | copies, ticks, "read on another device", group changes, missed calls, muted chats | plain writes |
| `entry_ids` | the id of each of them except ticks and reads, saved after the entry has settled | plain writes |
| `plain_tasks` | notifications and blue ticks that a plain write has made | plain writes |
| `finished_tasks` | up to which number each kind of work is done, and `delivered`, `ids`, `real` | plain writes |
| `receipt_progress` | what each device has | plain writes |
| `task_hints` | users with open work | plain writes |

## Switches

| Setting | |
|---|---|
| `CHAT_JOURNAL=true` | Enough by itself. It turns on the four `CHAT_SPLIT_*` and the `CHAT_FIX_*` that it needs, and sets `CHAT_FANOUT_CALLS` to 256 if it is not set |
| `CHAT_ACK_BATCH=true` | One queue for the acks of all users instead of a timer for each. Only with the journal |
| `CHAT_GROUP_LOG=full` | One log for each group instead of copies, see below. Off |
| `CHAT_KEEP_HISTORY=true` | Messages stay for 30 days, also after all devices have them, see below. Off |
| `GROUP_SEND_JOIN_TIMES=true` | In Group, and the default: somebody who joined later does not get a message from before |

All are in [chat.md](chat.md#configuration). Set them before the first message, the same on every Chat server, and do not change them. The service does not check that.

## One log for each group

An experiment, `CHAT_GROUP_LOG`, off. Without it, a message to a group of 100 is written 100 times. With `full` it is written once more, into the log of the group (`group_messages`), and each member has only a few numbers (`group_progress`).

1. **Accept.** As before: one heavy write in the log of the sender, then the single tick.
2. **The group's log.** A worker gives the message to the master of the group. That is the master of the shard that the group's id belongs to; many groups share a shard. The group's log is a journal like that of a user, with its own numbers.
3. **Members.** The worker offers the message to each member's master. It answers when it is sure that it, or the next master, will find the message: a hint is saved, and ZooKeeper has confirmed. No row for the message is written.
4. **Devices.** The master sends it with a number of the member's log that is used only for this one time. After a new connection the message comes again with another number, and the app knows its id.
5. **Numbers.** Acks are saved together after 200 ms: "this device has the group up to 1007". The numbers only grow. After a crash everything above them is read from the group's log again.
6. **Who may see it.** The version of the group in each message is compared with the times in which the user was a member (`GetStays`). A former member still gets what was sent before he left.

| | Rule | What goes wrong without it |
|---|---|---|
| 1 | A tick is made only for rows that the confirmed one leads to, from name to name (`prev_seq`) | A failed write leaves the row 1006. The phone has 1005 and 1007. A page that is read later shows all three: a false tick |
| 2 | If two rows contradict each other, a device's number stops at the first until the ticks for both are told | After a crash nobody can tell which of the two the phone had: a lost tick, or a false one |
| 3 | An ack counts for group messages only if this master sent that number on this connection (`AckLogRequest.conn_id`) | A phone got the entry 68 from the next master. The old one had given it a group message as 66, which was lost on the way, and takes 68 as "has all": lost |
| 4 | A message that is in the log twice is given twice | With only the later one, a newer message of the same sender overtakes it |
| 5 | A row that a named later one does not lead to is not sent | It comes before the message that its sender wrote before it |
| 6 | An ack that does not count leaves the group messages below it waiting; after 30 s they are sent again | They count as arrived for sending, but nobody has them: lost until the phone connects again |

**The price.** All members of a group need one master. If it is slow or away, single ticks go on, but the whole group waits for its messages. Without it only the members on that server wait.

## History on the server

An experiment, `CHAT_KEEP_HISTORY`, off. The HLD deletes a message when all devices of the user have it. With this switch it stays until its 30 days are over, and memory lets it go as before.

- **A new phone** starts at the beginning of its log, and of each group, also if it takes the place of another phone. A website still gets old chats from the phone.
- **Own direct messages.** They are saved in the log of the receiver. The sender's log has a copy only if he has a second device. With the switch it always has one, or a new phone would show half of each chat.
- **The price.** More disk: every message for 30 days. And one more plain write for each direct message of somebody with one device, and one more frame to that device.
- What was deleted before the switch was on does not come back.

## When a server dies

| Moment | What happens |
|---|---|
| Before the message is saved | No tick. The app sends the same id again |
| Message saved, no answer | The app sends it again and hears "duplicate", which is a single tick. The new master finds the hint and sends the copies |
| Kafka has the copy, no report | The task is still there. The next master gives it to Kafka again, and the logs know the id |
| Copy written, not settled | The worker was not told "saved", so the copy comes again. The new master knows the id, or takes the old row for a stray |
| Ack saved, double tick not told | The next load makes the tick again |
| Finished tasks not noted yet | Up to 30 s of them are done again. The logs know the ids, and the app ignores a tick that it has |
| An old master goes on | Its batches count until the new one has claimed the user, who then finds them; after that they are refused. ZooKeeper does not confirm its plain writes, so nobody hears "saved" |

With the default settings a shard and the Kafka partitions of a killed server are free after about 10 s.

## Known limits

- **ZooKeeper is asked more often.** While it does not answer, copies, ticks and reads wait. Single ticks go on until the server notices that its session is lost; then it stops all work.
- **Many plain writes.** A group of 100 still costs about 211. They go to all shards, and each waits for the disk.
- **A message after a long silence** costs 11 plain writes and 18 reads (2 and 9 without the journal), because the log is loaded and put away for it.
- **A takeover reads more.** A slave has only what heavy writes saved, so the plain tables are read for each user. After a change of the ring every active user of the shard is loaded again.
- **After a shard was away,** copies for it can come up to 30 s after its new master: the open direct tries are not woken.
- **One slow log** can hold up a worker lane for 3 to 5 s, if a record is only for this user or for a group in which more than half are slow.
- **Notifications and media links** are lost if Kafka loses them. Copies and ticks are not.
- **An ack is one number.** If the app loses an entry inside, the server does not see it. There is also no answer to an ack.
- **An id that is used twice.** Accepting a message does not look into `entry_ids`. A client that takes the id of an old copy for a new message in the same log is refused only if that id is still in memory.
- **More than about 1,000 entries a minute for one user** cost one read of ids for each write.
- **Clocks.** Two servers may differ by less than a minute, and deletes are dated one day ahead.
- Not tested: more than one data centre, and data that is days old.

How it was tested and what it costs: [the report](../../CASSANDRA_WRITE_OPTIMIZATION_REPORT.md).
