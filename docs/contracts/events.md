# Kafka contract

Kafka runs in KRaft mode. Values are Protobuf; keys are the id as text. Every value starts with `EventMeta`. Only add fields. A breaking change gets a new topic name.

## Topics

| Topic | Key | Value | Producer | Consumers (group) | Kept |
|---|---|---|---|---|---|
| `user.events` | user id | `user.v1.UserEvent` | User (outbox) | Chat (`chat-user-events`), Connection (`connection-user-events`), Group (`group-user-events`), Media (`media-user-events`), Notification (`notification-user-events`), Presence (`presence-user-events`) | 7 days |
| `group.events` | group id | `group.v1.GroupEvent` | Group (outbox) | Chat (`chat-group-events`), Call (`call-group-events`) | 7 days |
| `media.events` | user id | `media.v1.MediaEvent` | Media (outbox) | User (`user-media-events`) | 7 days |
| `chat.copies` | id of the log's owner | `chat.v1.CopyTask` | Chat (task rows) | Chat (`chat-copies`) | 3 days |
| `chat.copies.retry` | id of the log's owner | `chat.v1.CopyTask` with `only_user_ids` | Chat (copy workers) | Chat (`chat-copies-retry`) | 7 days |
| `chat.receipts` | id of the user who gets them | `chat.v1.ReceiptBatch` | Chat (task rows) | Chat (`chat-receipts`) | 3 days |
| `chat.media-links` | message id | `chat.v1.MediaLinkChanged` | Chat (task rows) | Media (`media-links`) | 7 days |
| `notify.push` | user id | `notification.v1.PushCommand`: `message`, `dismiss`, `retract`, `missed_call` | Chat (task rows) | Notification (`notification-push`) | 1 day |
| `notify.calls` | user id | `notification.v1.PushCommand`: `ring`, `stop_ring` | Call (sent directly) | Notification (`notification-calls`) | 1 hour |
| `failed.<service>` | original key | `common.v1.FailedRecord` | The consumer that gave up: `failed.chat`, `failed.connection`, `failed.group`, `failed.media`, `failed.user`, `failed.notification`, `failed.presence`, `failed.call` | People, with `kcat` or the service's `redrive` command | 14 days |

Partitions: 6 locally, 1 for `failed.*`. Copies: 1 locally; in production 3 with `min.insync.replicas=2`. Topics are created by `deploy/`, and automatic creation is off.

`notify.calls` is separate so that a backlog of message pushes never delays ringing.

## Producer rules

- `acks=all`, idempotent producer, timeout 5 s.
- User, Group and Media write the event to their outbox table in the same transaction as the change. Chat writes it as a `task` row in the same batch as the change. Both delete the row only after Kafka confirms it.
- Call sends directly, because a late ring is useless. If Kafka does not answer in 2 seconds, the ring push is given up; connected devices still ring.
- `meta.event_id` is created once and stored with the row, so a repeat has the same id. Chat uses a UUIDv5 of (log owner, task sort key).
- The trace context goes into the record headers `traceparent` and `tracestate`.

## Consumer rules

- Commit an offset only when that record and all earlier ones in the partition are finished.
- Work on different keys in parallel, and on one key in order (keyed lanes). At most 1,000 unfinished records per partition (Chat: 16 for each lane, for all partitions together); then stop fetching it.
- Records can arrive twice. Each effect below is safe to repeat.
- A temporary error is retried without a limit, waiting 200 ms up to 30 s with jitter. An alert fires when a record is older than 1 minute.
- A record that can never succeed (cannot be decoded, invalid ids) goes to `failed.<service>`, then its offset is committed. If that write fails, the consumer keeps trying and does not commit.

| Consumer | Effect | Why a repeat is harmless |
|---|---|---|
| Chat, `chat.copies` and `.retry` | Append the copy to each member's log | `id` row in each log |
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

Call keeps nothing about a user for longer than 12 hours, so it does not read `user.events`. In that time a deleted account cannot start a call, because its Redis state is `deleted`.
