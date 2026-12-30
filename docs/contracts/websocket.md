# WebSocket contract

`GET /v1/ws` through the gateway, upgraded to a WebSocket. The Connection service owns this contract.

- **Login:** phones send `Authorization: Bearer <access token>`. The website sends the cookie `chat_at`. The server checks the `Origin` header of the website.
- **Format:** each text message is one JSON object, at most 64 KB from the app and 512 KB from the server. Binary messages are refused.
- **Names:** `snake_case`. Times are Unix milliseconds. Ids are UUID text. Bytes are base64. Enums are lower-case words.
- **Unknown fields and frame types must be ignored** by both sides, so that new ones can be added.

```json
{ "type": "msg.send", "id": "0197...", "data": { } }
```

`id` is made by the app and comes back in the answer. The server's own events have no `id`.

**Chat reference:** `{ "kind": "direct", "id": "<other user id>" }` or `{ "kind": "group", "id": "<group id>" }`. In a direct chat each side names the other person.

**Position:** `{ "saved_at_ms": 1766650000000, "message_id": "0197..." }`. Compare the time first, then the id as text.

---

## 1. Life of a connection

1. The app connects and sends `hello` within 5 seconds.
2. The server answers `welcome`, then sends everything the device has not confirmed as `log.batch` frames.
3. The server sends a WebSocket ping every 25 seconds and closes the connection if no pong arrives within 10 seconds. The app may send `ping` to check from its side.
4. Before its access token expires (10 minutes), the app gets a new one over HTTP and sends `auth.refresh`. On the website the new cookie is not visible to an open socket, so the refresh answer also contains the token.
5. After a close, the app reconnects after a random 1 to 5 seconds, and doubles the wait after each failure up to 60 seconds.

| Close code | Meaning | The app should |
|---|---|---|
| 1001 | Server is stopping | Reconnect with the random wait |
| 1008 | Bad frame or `hello` missing | Report a bug, reconnect with the longest wait |
| 1009 | Frame too large | The same |
| 4401 | Token expired | Refresh the token, then reconnect |
| 4403 | The device may not connect. Reason text: `logged_out`, `removed` or `account_deleted` | Go to the login screen. After `account_deleted`, and on a website also after the other two, delete the local data |
| 4408 | No signal from the app | Reconnect |
| 4409 | The same device connected again | Do nothing |
| 4429 | The app reads too slowly | Reconnect; the server sends the rest again |

---

## 2. Frames from the app

| Type | Data | Answer |
|---|---|---|
| `hello` | `saved_seq` (highest log seq saved on this device, 0 if none), `app_open`, `app_version` | `welcome` |
| `ping` | none | `pong` |
| `auth.refresh` | `access_token` | `ok` or `error`. The token must be for the same user and device |
| `msg.send` | see below | `msg.ack` or `msg.reject` |
| `log.ack` | `seq`: everything up to here is saved in the local database | none |
| `chat.read` | `chat`, `read`: list of `{ sender_id, up_to: position }`, at most 100 | `ok` |
| `chat.delete` | `chat`, `up_to_ms` | `ok` |
| `app.state` | `open`: true when the app comes to the front | `ok` |
| `presence.watch` | `chat`: the chat that was opened | `presence.watching` |
| `presence.unwatch` | none | `ok` |
| `typing` | `chat`, `kind`: `text`, `voice` or `stopped`. Repeat every 5 seconds while typing | none |
| `call.start` | `call_id`, `chat`, `video` | `call.started` |
| `call.ringing` | `call_id` | none |
| `call.accept` | `call_id` | `call.joined` |
| `call.decline` | `call_id`, `busy` | `ok` |
| `call.hangup` | `call_id` | `ok` |
| `call.signal` | `call_id`, `payload` (SDP or ICE candidate) | `ok` or `error` |
| `call.join` | `call_id` | `call.joined` |

### `msg.send`

The frame's `id` is the message id, a UUIDv7 that the app saves before sending and reuses on every retry.

```json
{
  "type": "msg.send",
  "id": "0197a1b2-...",
  "data": {
    "chat": { "kind": "direct", "id": "0196..." },
    "prev_id": "0197a1b1-...",
    "content": { "text": { "text": "Hello" }, "mentions": [], "forwarded": false }
  }
}
```

`prev_id` is the last message this device sent in this chat, or `null` for the first. Edits, deletes and reactions are part of the same chain.

`content` holds exactly one of:

| Key | Fields | Limits |
|---|---|---|
| `text` | `text` | 4,096 characters |
| `media` | `file_id`, `kind` (`photo`, `video`, `voice`, `document`), `key`, `sha256`, `size_bytes`, `mime_type`, `file_name`, `preview`, `width`, `height`, `duration_ms`, `caption` | caption 1,024 characters, preview 8 KB |
| `gif` | `giphy_id`, `url`, `width`, `height` | URL must be on `giphy.com` |
| `edit` | `target_id`, `text`, `mentions` | own message, within 15 minutes |
| `delete` | `target_id` | own message, or any group message for admins, within 3 hours |
| `reaction` | `target_id`, `emoji` (empty removes it) | 32 bytes |

With `text`, `media` and `gif` also: `reply_to` `{ message_id, sender_id, snippet }` (snippet 200 characters), `mentions` (user ids, at most 50), `forwarded`.

### Rules for the app when sending

- Keep unsent messages in the local database. At most 16 messages may be waiting for an answer.
- No answer in 10 seconds, or `error` with `retry: true`: send the same frame again, waiting 1 s, 2 s, 4 s ... up to 60 s, with jitter.
- `msg.reject` is final, except `prev_missing`. Remove the message from the chain: the next waiting message now points to the one before it.
- `prev_missing` carries `last_id`, the last message the server has from this device in this chat:
  - The app still has unsent messages after `last_id`: send those first, in order.
  - Otherwise point the waiting message to `last_id` (or `null`) and send it again. This also covers a message that the user cancelled after the server had already saved it.

---

## 3. Frames from the server

| Type | Data |
|---|---|
| `welcome` | `conn_id`, `server_time_ms` |
| `pong`, `ok` | none |
| `error` | `code`, `message`, `retry`, `retry_after_ms` |
| `msg.ack` | `saved_at_ms`, `duplicate`. Single tick |
| `msg.reject` | `reason`, `last_id` |
| `log.batch` | `entries`: at most 256, in `seq` order |
| `presence.watching` | `allowed`, `current`: the same data as `presence.update`, or `null` |
| `presence.update` | `user_id`, `online`, `last_seen_ms` (0: unknown) |
| `typing.update` | `chat`, `user_id`, `kind`. Hide it after 7 seconds without a new one |
| `call.started` | `result`, `call_id`, `access`, `ring_until_ms` |
| `call.joined` | `result`, `access`, `peer` `{ user_id, device_id }` (direct calls) |
| `call.incoming` | `call_id`, `chat`, `caller_id`, `video`, `expires_at_ms` |
| `call.ringing` | `call_id`, `user_id` |
| `call.accepted` | `call_id`, `user_id`, `device_id`. The caller now sends its offer |
| `call.stopped` | `call_id`, `reason`: `answered_elsewhere`, `declined`, `busy`, `no_answer`, `cancelled`, `ended` |
| `call.signal` | `call_id`, `from_user_id`, `from_device_id`, `payload` |
| `call.available` | `call_id`, `group_id`, `caller_id`, `video`, `active`. Shows or hides "Join call" |
| `transfer.update` | `transfer_id`, `state`: `started`, `part_ready`, `part_saved`, `uploaded`, `finished`, `cancelled`; `part` |
| `media.requested` | `request_id`, `file_id`, `message_id`. The phone uploads this file again |
| `media.ready` | `request_id`, `file_id` (empty: the phone no longer has it) |

`msg.reject` reasons: `prev_missing`, `not_member`, `admins_only`, `unknown_chat`, `you_blocked_user`, `target_not_found`, `too_late`, `not_allowed`, `id_conflict`, `invalid`.

`error` codes:

| Code | retry | Meaning |
|---|---|---|
| `rate_limited` | yes, after `retry_after_ms` | More than 60 messages a minute |
| `unavailable` | yes | The shard, Redis or another service does not answer |
| `busy` | yes | A queue is full |
| `bad_request` | no | The frame cannot be read |
| `forbidden` | no | Not allowed |
| `not_found` | no | No such call or chat |

Call `result`: `ok`, `answered_elsewhere`, `ended`, `full`, `not_allowed`, `already_running`.

`access` is one of `{ "ice": { "servers": [ { "urls", "username", "credential" } ], "expires_at_ms" } }` and `{ "livekit": { "url", "token" } }`.

---

## 4. The log

All lasting data reaches a device as numbered log entries. The numbers grow, may have gaps, and differ between users.

```json
{ "type": "log.batch", "data": { "entries": [
  { "seq": 812, "entry_id": "0197...", "own": false, "message": {
      "message_id": "0197...", "chat": { "kind": "group", "id": "0195..." },
      "sender_id": "0196...", "sender_device_id": "0196...", "prev_id": null,
      "saved_at_ms": 1766650000000, "content": { "text": { "text": "Hi" } } } }
] } }
```

Each entry has one of:

| Key | Meaning for the app |
|---|---|
| `message` | A message, edit, delete or reaction. For `delete`, the server adds `target_sender_id`, `target_saved_at_ms` and `by_admin` |
| `receipts` | List of `{ chat, from_user_id, kind: delivered or read, up_to, except }`. All of your messages in the chat up to that position, except those saved at the times in `except`: a list of `{ first_ms, last_ms }`, both included. The receipt says nothing about them. `except` is absent if it is empty, and is sent only with `CHAT_FIX_BLOCKED_TICKS` or `CHAT_FIX_EXPIRED_TICKS` |
| `read_sync` | `{ chat, read }`: read on another of your devices. Remove its notifications |
| `chat_deleted` | `{ chat, up_to_ms }`: delete your copy up to that time |
| `group_event` | `{ group_id, version, actor_id, change }`, where `change` has one of `created`, `members_added`, `members_removed`, `role_changed`, `info_changed`, `policy_changed`. Load the group over HTTP if you do not have it |
| `account_changed` | `{ area: profile, blocks or devices }`: load it again over HTTP |
| `missed_call` | `{ call_id, chat, caller_id, video, started_at_ms }` |
| `chat_settings` | `{ chat, muted_until_ms }`: 0 not muted, -1 always |

### Rules for the app when receiving

1. Save the batch in the local database, then send `log.ack` with the highest `seq`. Collect acks for up to 200 ms. Never acknowledge before saving.
2. Ignore an entry whose `entry_id` is already saved, but still acknowledge it.
3. `own: true` means that this device sent the message. `content` is missing; treat it as `msg.ack`.
4. Sort a chat by `saved_at_ms`, then by `message_id`.
5. If `prev_id` is set and that message is not on the device, hold the new one until it arrives, for at most 10 seconds. If `prev_id` is `null`, show it at once.
6. An edit, delete or reaction whose target is missing is kept and applied when the target arrives.
7. Delete always wins. Between two edits, the later `saved_at_ms` wins, then the higher `message_id`.
8. A receipt lower than the one already known is ignored. In a group, count a tick only when every current member has reached the message.
   - Only if receipts can have `except`: put them together. A message has the tick if any receipt gives it, and a tick never goes away. A message that was delivered is also read if a `read` receipt has a position at or after it.
   - Only if the [list of members](http-api.md) has `joined_at_ms`, which the server sends unless `GROUP_SEND_JOIN_TIMES` is `false`: count the members who joined before the message was saved and still are members.

---

## 5. Which service answers

| Frames | Service |
|---|---|
| `msg.*`, `log.*`, `chat.*` | Chat |
| `app.state`, `presence.*`, `typing*` | Presence |
| `call.*` | Call |
| `transfer.update`, `media.*` (server to app only) | Media |
| `hello`, `ping`, `auth.refresh` | Connection itself (with Chat's `Attach`) |
