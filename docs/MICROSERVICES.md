# Microservices

How the backend from the [high-level design](HLD.md) is split. Details are in the [low-level design](LLD.md).

## Services

| Service | Job | Owns | Details |
|---|---|---|---|
| **Connection** | Holds the WebSockets, passes frames between devices and services | Redis: which server each device is on, message limits | [connection](lld/connection.md) |
| **Chat** | Checks, saves, copies and delivers messages, ticks, edits and deletes | Cassandra `chat` | [chat](lld/chat.md) |
| **User** | Login, tokens, devices, profiles, blocks, contact matching, account deletion | PostgreSQL `user_db`; Redis copy of blocks | [user](lld/user.md) |
| **Group** | Groups, members, roles, permissions | PostgreSQL `group_db`; Redis copy of members | [group](lld/group.md) |
| **Presence** | Online, last seen, typing | Redis | [presence](lld/presence.md) |
| **Media** | Upload and download passes, file lifetime, history transfer | PostgreSQL `media_db`; file storage | [media](lld/media.md) |
| **Call** | Ringing, answering, passes for TURN and LiveKit, missed calls | Redis | [call](lld/call.md) |
| **Notification** | Pushes to phones, push tokens, muting | PostgreSQL `notification_db` | [notification](lld/notification.md) |

Ready-made: **Envoy** (gateway), **LiveKit** (group calls), **coturn** (relay for direct calls), **ZooKeeper** (Chat's shard list and masters).

## Who calls whom

| From | To | Why |
|---|---|---|
| Gateway | Connection, User, Group, Media, Call, Notification | WebSocket and HTTPS from the apps |
| Connection | Chat, Presence, Call | Frames from the apps |
| Chat, Presence, Call, Media | Connection | Events for connected devices |
| Chat, Call, Presence | User, Group | Fill a missing Redis entry |
| Chat | User | Daily check of the device list |
| User | Chat | Register a device before it gets its tokens |
| User | Media | Check a new profile photo |
| Media | User | Check the devices of a transfer |
| Group | User | Check that new members exist |
| Call, Notification | Chat | Missed calls and mutes for the user's devices |
| Notification, Call | User | Names |
| Notification | Group | Group names |

Everything else goes through Kafka, see the [event contract](contracts/events.md).

## Locked decisions

**Communication**
- gRPC between services. WebSocket for live traffic, HTTPS with JSON for the rest. Kafka when the caller does not need to wait: copies, ticks, notifications, cleanup.
- The gateway checks the login token. Each service checks permissions.
- Kubernetes service names find services. ZooKeeper is only for Chat's shards and masters.
- APIs only gain fields. A breaking change gets a new version. Events are Protobuf.
- Only expected callers are allowed inside the network. Encrypted service identities come later.

**Observability**
- JSON logs with user, message and trace ids. Never message text, OTPs, tokens or full phone numbers.
- One trace through gRPC and Kafka. Keep all error and slow traces, and 1% of the rest.
- Every service measures requests, errors and response time, and has "running" and "ready" checks.
- Alerts are about user impact, not CPU.

**Resilience**
- A short time limit on every call. Up to 3 retries with a growing wait, only when a repeat is safe.
- Stop calling a failing service for a few seconds, then try once. A separate limit for each dependency.
- Full queues slow senders down and never drop messages. Typing is dropped first.
- If Kafka is down, chat still saves, and ticks and tasks wait in Cassandra.
- Failing tasks go to a failed-tasks topic with an alert.

**Data**
- Each service owns its data, with its own database and login. Others use gRPC or copies fed by Kafka.
- Only User and Group write the Redis copy of blocks and members.
- Events are saved with the change and then sent to Kafka (outbox).
- User announces an account deletion; each service deletes its own data and retries until it is done.

**Consistency**
- Exact: saving messages, duplicates, removals, blocks. A removal or block is confirmed only after Redis has it.
- Other copies are normally less than a second late. Events carry versions, and older ones are ignored.
- A daily job compares copies with their owner and repairs them.

**Code**
- One repository, one Go module for each service, linked by a workspace. Contracts are in `proto/`.
- `shared/` holds only logging, settings, tracing and test helpers. The one exception is the shard-routing package, because Connection and Chat must agree exactly on who owns a user.
- Build order: User, Connection, Chat, Group, Presence, Media, Notification, Call.
