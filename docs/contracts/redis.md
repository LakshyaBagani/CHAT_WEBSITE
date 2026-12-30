# Redis contract

One Redis with a standby. Eviction policy `volatile-lru`: only keys with a TTL can be evicted, so the member and block copies stay.

Redis runs **without persistence** (`save ""`, `appendonly no`). An empty Redis is safe, because entries are loaded from PostgreSQL. A restart with old data from disk is not: it could bring back a member whose removal was already confirmed.

## Connecting

| Setting | Meaning |
|---|---|
| `REDIS_ADDR`, `REDIS_PASSWORD` | `host:port` and the password |
| `REDIS_TLS` | `true`: every connection uses TLS 1.2 or later. The default is `false`, for the local setup |
| `REDIS_CA_FILE` | Only for a private CA: a PEM file with its certificate. The CAs of the system stay trusted. It is an error without `REDIS_TLS=true` |

With TLS, the certificate must have the host of `REDIS_ADDR` as a name and be signed by a trusted CA. No setting turns this check off. AWS ElastiCache accepts a password only with TLS; its certificates come from a CA that the system knows.

## Keys

**Only the writer in this table changes a key.** Other services read only the keys that name them as readers.

| Key | Type | Content | Writer | Readers | TTL |
|---|---|---|---|---|---|
| `acl:user:{user_id}` | hash | `_v` version, `_s` `active` or `deleted`, and one field `<blocked user id>` = `1` for each person this user blocked | User | Chat, Call, Presence | none |
| `acl:group:{group_id}` | hash | `_v` version, `_send` `all` or `admins`, and one field `<user id>` = `m` or `a` for each member. With `GROUP_SEND_JOIN_TIMES` (the default), also `_j:<user id>` = the time in ms when the member joined, and `_n:<user id>` = the version of the group with which he did; it comes and goes together with the role | Group | Chat, Call, Presence | none |
| `profile:{user_id}` | string | `Profile` protobuf | User | User | 1 hour |
| `link:{link_id}` | hash | `secret_hash`, `code`, `state` `waiting` or `approved`, `user_id`, `device_id`, `name` | User | User | 3 minutes |
| `link:code:{code}` | string | link id | User | User | 3 minutes |
| `link:tries:{user_id}` | counter | wrong link codes | User | User | 10 minutes |
| `dev:otp:{phone}` | string | last OTP. **Only when `APP_ENV=dev`** | User | User | 5 minutes |
| `conn:user:{user_id}` | hash | `<device id>` = `<server>\|<conn id>\|<kind>\|<expires ms>` | Connection | Chat | 90 seconds |
| `rl:msg:{user_id}` | string | rate limiter state (GCRA) | Connection | Connection | 2 minutes |
| `pres:open:{user_id}` | hash | `<device id>` = `<conn id>\|<expires ms>` for each open app | Presence | Presence | 90 seconds |
| `pres:seen:{user_id}` | string | last seen, ms | Presence | Presence | none |
| `pres:watch:d:{user_id}` | hash | who has the direct chat with this user open: `<watcher user id>:<device id>` = expires ms | Presence | Presence | 90 seconds |
| `pres:watch:g:{group_id}` | hash | the same for a group chat | Presence | Presence | 90 seconds |
| `pres:watching:{device_id}` | string | the one chat this device watches | Presence | Presence | 90 seconds |
| `call:{call_id}` | hash | `rev` (grows with every change; a write needs the one it read), `kind`, `chat_id`, `state`, `reason`, `ring_until_ms`, `look_at_ms`, `room_lost`, `caller`, `caller_device`, `callee`, `callee_device`, `video`, `blocked`, `started_ms`, and `p:<user id>` for people in a group call | Call | Call | 12 hours |
| `call:group:{group_id}` | string | running call id | Call | Call | 12 hours |
| `call:timers` | sorted set | call id, scored by the time to look at it | Call | Call | none |
| `notif:seen:{event_id}` | string | `claimed:<claim id>` or `sent` | Notification | Notification | Claimed: 60 seconds, or 12 seconds if the command expires within 60 seconds, as a ring does. Renewed before each try. Sent: 24 hours |

Braces in this table mark the variable part of a name; they are not in the real key.

## Writing the member and block copies

One Lua script per owner, `acl_put(key, version, fields...)`:

1. If the key exists and its `_v` is equal or higher, change nothing.
2. Otherwise delete the key and write `_v` and all fields.

The whole list is written each time: 1,024 members are about 50 KB. A slow reload can therefore never bring back a removed member, because its version is lower.

After the write, the owner calls `WAIT <REDIS_WAIT_REPLICAS> 100`. In production the value is 1, so a confirmed removal is also on the standby. Locally it is 0. If too few standbys answer, the change counts as not confirmed (503).

## Reading them

- Direct chat from A to B: `HMGET acl:user:B _v _s A` and `HMGET acl:user:A _v _s B` in one pipeline.
- Send to a group: `HMGET acl:group:G _v _send A`.
- Copy to a group: `HGETALL acl:group:G`. Fields that begin with `_` are not members. With `CHAT_JOURNAL`, if `_v` is lower than the version that allowed the message, Chat calls `LoadGroupAcl` instead.
- `_v` missing means a miss: call the owner's `LoadUserAcl` or `LoadGroupAcl`. It fills the key and returns the data.
- **Fail closed.** If neither Redis nor the owner answers, the caller answers "try again". It never guesses.

## If all data is lost

| Keys | How they come back |
|---|---|
| `acl:*` | From PostgreSQL, on the first miss |
| `conn:*` | Each Connection server writes all its devices again within 30 seconds, sees that they were missing, and attaches them to Chat again |
| `pres:*` | With the next 30-second refresh. Last seen is unknown until the user closes the app again |
| `call:*` | Running direct calls go on between the devices. Ringing calls stop. Group calls can be joined again |
| `link:*` | The website shows a new code |
| `rl:*`, `notif:*` | Start again. A push can be shown twice at most, and replaces itself on the phone |
