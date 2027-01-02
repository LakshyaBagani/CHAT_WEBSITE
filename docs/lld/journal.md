# How Chat saves

Each user has one log: messages, ticks and other entries with numbers that only grow. The logs of all users of a shard are in the [range](../contracts/storage.md#1-bookkeeper-the-logs-of-chat) of the shard, in BookKeeper. This page explains how [Chat](chat.md) changes them. The Kafka records are in [events.md](../contracts/events.md#consumer-rules).

## Two kinds of changes

| | Batch | Plain change |
|---|---|---|
| For | what a user sends, edits, deletes; his devices, profile and blocks; deleted chats and accounts | copies for others, acks, ticks, reads, finished work, clean-up |
| Says | "save this only if I am still the owner and nothing has changed" | "this is true, whatever else has changed" |
| Waits for | the last change of this user | nobody; up to 100 entries or 256 KB go together |

Both are entries in the same ledger, and both count only when 2 bookies have them on the disk.

**Why two?** In an earlier version the storage was Cassandra, where a write with a condition needs four rounds between the servers and a plain one needs one. In BookKeeper both cost the same. The division stays, because it lets one user have a message, 100 acks and their ticks on the way at the same time, and because all rules below were tested with it.

## Words

- **Entry:** a line in a user's log, with a number (`seq`). A message, a tick, "read on another device".
- **Master:** the one Chat server that owns a user's shard now. An **old master** was replaced and may not know it yet.
- **Settled:** the change was saved, *and* this showed that nobody has replaced this master. BookKeeper shows it: a new master closes the ledger of the old one first, so what the ledger has taken came from the master. With `CHAT_PLAIN_PROVES=false` the server asks ZooKeeper after the write instead.
- **Stray:** a row of a change that seemed to fail. Nobody was told about it.

## How it works

A group message. For a direct message the first log is the receiver's, and the copy goes to the sender's other devices.

```mermaid
sequenceDiagram
    participant S as Sender
    participant M as Master of the sender
    participant B as BookKeeper
    participant K as Relay of the sender's server
    participant R as Master of a member
    participant D as Member's phone
    S->>M: message
    M->>B: batch: message, id, copy task
    B-->>M: on the disks of 2 bookies
    M-->>S: single tick
    M->>K: copy task
    K->>R: copy
    R->>B: plain: entry, notification task
    B-->>R: on the disks of 2 bookies: still the master
    R-->>K: saved
    R->>D: message
    K-->>M: report: who is left
    D->>R: ack
    R->>B: plain: the phone has everything up to N
    R->>M: double tick, with others of this moment
    M->>B: plain: entry with the tick
    B-->>M: on the disks of 2 bookies: still the master
    M->>S: double tick
    M-->>R: saved
```

1. **Accept.** The single tick goes out after the batch is saved. Messages that wait together share one.
2. **Plain changes.** One at a time for each user, with all that waits: entries, acks (after 200 ms), finished tasks and deletes (after at most 30 s).
3. **Settled.** Only then a caller hears "saved", a device gets the entry, and its tasks begin. If there is nothing to save, an empty write asks. If the write fails, its numbers are never used again, and the content comes back with new ones.
4. **The chain.** Each entry names the real one before it (`prev_seq`). What lies between the two is a stray. A new master goes from the highest row down and knows which rows count.
5. **Gaps.** The master remembers the numbers of failed changes and leaves them out when it reads old entries. It deletes them once a real entry above them is saved.
6. **Double ticks.** When an ack is saved, the ticks for the newly confirmed entries are made in memory, one task for each sender. Only "all ticks up to N are told" is saved. After a crash the rest is made again from the entries.
7. **Work and reports.** The relay of the server that has the task makes the first try for copies and ticks. When it has 16,384 of them under way, and with `CHAT_RELAY=false`, Kafka gets the task instead, and a worker tries. Both try once for each user and tell the master who is left. The task ends when nobody is left. Notifications and media links end when Kafka has them.
8. **Direct tries.** The master brings a copy or ticks to the other logs itself, without Kafka, if the relay or a worker reports users who are left, if Kafka does not take the record within 2 s, if no report comes within 10 s after the workers have read past it, or if Kafka does not say for 30 s how far they are. Between two tries it waits 0.2 s, doubling up to 30 s.

## Rules that must hold

| | Rule | What goes wrong without it |
|---|---|---|
| 1 | "Saved" is said only for a settled entry | A server is paused, a new master reads the log, the old one wakes up. Its append is refused, but without the question a "nothing to do" from its old memory would still go out as an answer |
| 2 | A number is used once. A claim sets 1,000 aside, and every batch also has the condition `log_seq` | A batch without an answer takes a number that another entry has. The device confirms one and never gets the other |
| 3 | Each entry names the real one before it | A change seems to fail, its copy is saved again as 8, and the row 7 is there too. The log has the message twice |
| 4 | A batch takes the open plain jobs along with new numbers | Its entry does not name the plain one that is still on its way. That one is confirmed, but every later master skips it: lost |
| 5 | If a load finds a highest entry that nothing proves, the next change is a batch whose entry names it | The new master says "I have it". The old one, who thinks that its change failed, saves an entry that skips it. The next master believes that entry: lost |
| 6 | The saved number `ids` ("up to here all ids are saved and no stray is left") speaks only of earlier, confirmed changes | A stray counts, or a message is saved twice |
| 7 | Entries are deleted only up to a number that all devices have, whose double ticks are told, and below which all is clean, as it was before the last write that was taken began | An old master deletes the entry that shows that a row is a stray. Or it deletes what a device that was just linked still needs |
| 8 | "Ticks told up to N" never jumps over a tick that is still open | The server dies. The next one begins above the open tick, and the sender never gets it |
| 9 | "Tasks finished up to N" waits for the first unfinished one of its kind | The number would name both, and the open one would never be done after a crash |
| 10 | A hint is saved before the first change that leaves work behind | The server dies. Nobody looks at this user until somebody writes to him |
| 11 | A copy names the nearest earlier copy of the same sender and chat that is not finished yet; a log without that one refuses it | Message 2 arrives before 1. The phone confirms 2, and the tick covers 1 as well: a false tick |

BookKeeper alone already stops some of this: after a fence nothing of an old master can be added, and an entry has a place in one order or does not exist. The rules stay as a second guard; they cost no extra write.

## Settings

| Setting | |
|---|---|
| `CHAT_ACK_BATCH=true` | One queue for the acks of all users instead of a timer for each |
| `CHAT_KEEP_HISTORY=true` | Messages stay for 30 days, also after all devices have them, see below. Off |
| `GROUP_SEND_JOIN_TIMES=true` | In Group, and the default: somebody who joined later does not get a message from before |

All are in [chat.md](chat.md#configuration). Set them before the first message, the same on every Chat server, and do not change them.

## History on the server

An experiment, `CHAT_KEEP_HISTORY`, off. The HLD deletes a message when all devices of the user have it. With this switch it stays until its 30 days are over, and memory lets it go as before.

- **A new phone** starts at the beginning of its log, also if it takes the place of another phone. A website still gets old chats from the phone.
- **Without the switch** a new phone gets only what the old one had not confirmed yet. What was delivered is gone from the server; the old phone can copy it over.
- **Own direct messages.** They are saved in the log of the receiver. The sender's log has a copy only if he has a second device. With the switch it always has one, or a new phone would show half of each chat.
- **The price.** More disk: every message for 30 days. And one more plain change for each direct message of somebody with one device, and one more frame to that device.
- What was deleted before the switch was on does not come back.

## When a server dies

| Moment | What happens |
|---|---|
| Before the message is saved | No tick. The app sends the same id again |
| Message saved, no answer | The app sends it again and hears "duplicate", which is a single tick. The new master finds the hint and sends the copies |
| The relay or Kafka has the copy, no report | The task is still there. The next master tries again, and the logs know the id |
| Copy saved, no answer | Nobody was told "saved", so the copy comes again. The new master knows the id, or takes the old row for a stray |
| Ack saved, double tick not told | The next load makes the tick again |
| Finished tasks not noted yet | Up to 30 s of them are done again. The logs know the ids, and the app ignores a tick that it has |
| An old master goes on | The bookies refuse its appends once the new one has opened the range. So nobody hears "saved" and no device gets the entry |
| The bridge dies | The range stops, and Chat opens it again when a bridge answers. Open requests get `UNAVAILABLE` |
| A bookie dies | The client puts another one in its place, as long as 3 are left |

With the default settings a shard and the Kafka partitions of a killed server are free after about 10 s. Then the new master reads the last checkpoint and the ledgers after it, which takes longer the more there is.

## Known limits

- **The list of shards is fixed** when the data is made. More servers can share the shards, but there cannot be more shards than at the start.
- **Without ZooKeeper** all goes on until the server notices that its session is lost; then it stops all work.
- **A takeover of a shard reads the whole shard**, and the shard waits for that.
- **After a shard was away,** copies for it can come up to 30 s after its new master: the open direct tries are not woken.
- **One slow log** can hold up a worker lane for 3 to 5 s, if a record is only for this user or for a group in which more than half are slow.
- **Notifications and media links** are lost if Kafka loses them. Copies and ticks are not.
- **An ack is one number.** If the app loses an entry inside, the server does not see it. There is also no answer to an ack.
- **An id that is used twice.** Accepting a message does not look at the ids of copies. A client that takes the id of an old copy for a new message in the same log is refused only if that id is still in memory.
- **Clocks.** Two servers may differ by less than a minute.
- Not tested: more than one data centre, and data that is days old.

An earlier version saved in Cassandra; how that was tested and what it cost is in [the old report](../../CASSANDRA_WRITE_OPTIMIZATION_REPORT.md).
