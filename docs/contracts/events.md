# Kafka contract

Kafka runs in KRaft mode. Values are Protobuf; keys are the id as text. Every value starts with `EventMeta`. Only add fields. A breaking change gets a new topic name.

## Topics

| Topic | Key | Value | Producer | Consumers (group) | Kept |
|---|---|---|---|---|---|
| `user.events` | user id | `user.v1.UserEvent` | User (outbox) | Chat (`chat-user-events`), Connection (`connection-user-events`), Group (`group-user-events`), Media (`media-user-events`), Notification (`notification-user-events`), Presence (`presence-user-events`) | 7 days |
| `group.events` | group id | `group.v1.GroupEvent` | Group (outbox) | Chat (`chat-group-events`), Call (`call-group-events`) | 7 days |
| `media.events` | user id | `media.v1.MediaEvent` | Media (outbox) | User (`user-media-events`) | 7 days |
| `chat.copies` | id of the log's owner | `chat.v1.CopyTask` | Chat (task rows; with `CHAT_RELAY` only when too many are under way) | Chat (`chat-copies`) | 3 days |
| `chat.copies.retry` | id of the log's owner | `chat.v1.CopyTask` with `only_user_ids` | Chat (copy workers) | Chat (`chat-copies-retry`) | 7 days |
| `chat.receipts` | id of the user who gets them | `chat.v1.ReceiptBatch` | Chat (task rows; with `CHAT_RELAY` as for `chat.copies`) | Chat (`chat-receipts`) | 3 days |
| `chat.media-links` | message id | `chat.v1.MediaLinkChanged` | Chat (task rows) | Media (`media-links`) | 7 days |
| `notify.push` | user id | `notification.v1.PushCommand`: `message`, `dismiss`, `retract`, `missed_call` | Chat (task rows) | Notification (`notification-push`) | 1 day |
| `notify.calls` | user id | `notification.v1.PushCommand`: `ring`, `stop_ring` | Call (sent directly) | Notification (`notification-calls`) | 1 hour |
| `failed.<service>` | original key | `common.v1.FailedRecord` | The consumer that gave up: `failed.chat`, `failed.connection`, `failed.group`, `failed.media`, `failed.user`, `failed.notification`, `failed.presence`, `failed.call` | People, with `kcat` or the service's `redrive` command | 14 days |

Partitions: 6 locally, 1 for `failed.*`. Copies: 1 locally; in production 3 with `min.insync.replicas=2`. Topics are created by `deploy/`, and automatic creation is off.

`notify.calls` is separate so that a backlog of message pushes never delays ringing.

## Producer rules

- `acks=all`, idempotent producer, timeout 5 s.
- User, Group and Media write the event to their outbox table in the same transaction as the change. Chat writes it as a `task` row in the same batch as the change. Both delete the row only after Kafka confirms it. Chat then notes that the task is finished with its next write for the user, at most 30 s later ([storage.md 1.3](storage.md#13-the-state-of-a-user)).
- Call sends directly, because a late ring is useless. If Kafka does not answer in 2 seconds, the ring push is given up; connected devices still ring.
- `meta.event_id` is created once and stored with the row, so a repeat has the same id. Chat uses a UUIDv5 of (log owner, task sort key). Double ticks have no row: their id is a UUIDv5 of (log owner, everything that they say), so the same ticks have the same id after a crash.
- The trace context goes into the record headers `traceparent` and `tracestate`.

## Consumer rules

- Commit an offset only when that record and all earlier ones in the partition are finished.
- Work on different keys in parallel, and on one key in order (keyed lanes). At most 1,000 unfinished records per partition (Chat: 16 for each lane, for all partitions together); then stop fetching it.
- Records can arrive twice. Each effect below is safe to repeat.
- A temporary error is retried without a limit, waiting 200 ms up to 30 s with jitter. An alert fires when a record is older than 1 minute.
- A record that can never succeed (cannot be decoded, invalid ids) goes to `failed.<service>`, then its offset is committed. If that write fails, the consumer keeps trying and does not commit.

| Consumer | Effect | Why a repeat is harmless |
|---|---|---|
| Chat, `chat.copies` and `.retry` | Append the copy to each member's log | The id is in each log |
| Chat, `chat.receipts` | Append receipts to the sender's log | Apps ignore a position lower than the one they know |
| Chat, `user.events` | `device_logged_out`, `device_removed`: change the `dev` row. `profile_changed`, `blocks_changed`, `device_linked`, `device_removed`: append `AccountChanged`. `user_deleted`: mark the log deleted and delete its rows | States only move forward; entry id is made from the event id |
| Chat, `group.events` | Append the event to each member's log, and to the people it removed | `id` row; apps ignore a group version lower than the one they know |
| Connection, `user.events` | Close the device's connection after `device_removed` and `device_logged_out`, and all of the user's after `user_deleted` | Closing twice does nothing |
| Group, `user.events` | `user_deleted`: leave all groups | Already gone |
| Media, `user.events` | `profile_changed`: pin the new photo, unpin the old. `user_deleted`: delete transfers and files that have no link. `device_removed`: close its transfer | State checks in SQL |
| Media, `chat.media-links` | Add or remove a link | Primary key on message id; a removed link stays removed |
| Notification, `user.events` | `device_logged_out`, `device_removed`: delete the token. `user_deleted`: delete tokens and mutes | Already gone |
| Notification, `notify.*` | Send a push | `notif:seen:{event_id}`, and the phone replaces a push with the same tag |
| Presence, `user.events` | `user_deleted`: delete its keys | Already gone |
| Call, `group.events` | `members_removed`: take the person out of a running group call | Already gone |
| User, `media.events` | `transfer_closed` to a phone: log out the old phone | Checks the device's state |

**Ticks of several records in one entry.** Chat puts the ticks of all `chat.receipts` records that wait for one user into one log entry. After a crash Kafka can give the records again in other groups. With the `event_id` of the first record as `entry_id`, a known id could then have a higher position, which the app skips. So the id of such an entry is a UUIDv5 of the ids of all its records. One record alone keeps its id.

**Order of group copies.** If a member's shard does not answer for a minute, this copy goes on in `chat.copies.retry`, and later messages of the sender can pass it. `CopyTask.after_message_id` names the message that the same user had sent to the group before, from any device. A member's log takes the copy only after that one. If it does not have it, the copy for this member goes to `chat.copies.retry` at once. There the field is empty: the records of one sender are handled one after the other, each until everybody has it.

**Copies and ticks.** The records have `report`. The worker tries once for each user, does not use `chat.copies.retry`, and tells the master of the log that has the task who is left (`Settled`, through the internal gRPC service `chat.internal.PeerService`). It also tells it when nobody had to get anything. The task is finished only when nobody is left. [journal.md](../lld/journal.md) explains why. Every later try is made by that master directly, without Kafka, only for the users who are left. It also tries directly if Kafka does not take a record within 2 s, or if it hears nothing for 10 s after the workers have read past the record. A worker does not wait for one slow log: when half of the users have answered, the others have 0.5 s more and count as left then. A Chat server that was killed loses its partitions after 10 s (`session.timeout.ms`).

- `CopyTask.after_message_id` names the nearest earlier copy of the same sender and chat that is not finished. A log that does not have it refuses the later one, and that user counts as left.
- `GroupCopy.version` is the version of the member list that allowed the message. A worker does not use an older list. With `GROUP_SEND_JOIN_TIMES` (the default), a member whose joining has a later version than the message does not get it. If that version is not known, the time decides: a member who joined more than 10 seconds after the message was saved does not get it.
- A report can get lost, and Kafka can lose a record. The master asks every 5 seconds how far the groups have read. If they are past a record, or its partition now ends before it, and no report comes, the master gives the copy or the ticks itself. A lag alone never causes a second try.
- If Kafka does not take a copy or ticks within 2 seconds, the master gives them itself, and for 5 seconds this server does not ask Kafka for others.
- Several `chat.receipts` records in one entry: its id is always made from the ids of all of them, and there is one report for each.
- A worker takes the `chat.receipts` records of many users together and asks each Chat server once for up to 64 of them, because one call for each user after the other was slower than the ticks arrived. Each user still gets an entry of his own, and each report names only its own user.

**Copies and ticks with `CHAT_RELAY`.** The server that has the task makes the first try itself, without Kafka. Nothing else changes: the task stays in the log of its owner, with the same id, until every log has the copy or the ticks.

- A task is finished only after a report that nobody is left. A log counts as reached only when its server answers `DONE`, and it answers only after BookKeeper has the entry on a majority. A call that was sent, taken or broken off says nothing: that user counts as left.
- The master then gives the copy or the ticks to those who are left, as above. It does the same if it hears nothing for 10 s. A server that stops or is killed loses only the try; the next master finds the task in the log.
- Copies of one user go out one after the other. Ticks of all users of a server wait 50 ms for each other and leave together. The server that gets ticks waits 150 ms for more of them and saves those of one user as one entry. Each giver gets its answer after that.
- At most 16,384 tasks are under way on a server, and it holds at most 16,384 ticks that are not saved. More tasks go through `chat.copies` and `chat.receipts`, and more ticks are saved one by one. Nothing is dropped.
- The two topics and their workers stay, for these tasks and for what older servers have sent. Pushes, media links and all other events still go through Kafka.

Call keeps nothing about a user for longer than 12 hours, so it does not read `user.events`. In that time a deleted account cannot start a call, because its Redis state is `deleted`.
