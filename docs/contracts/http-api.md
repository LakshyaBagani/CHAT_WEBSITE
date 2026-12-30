# HTTP contract

JSON over HTTPS through the gateway. Locally: `http://localhost:18080`.

## Common rules

- **Login:** phones send `Authorization: Bearer <access token>`; the website sends the cookie `chat_at`. The gateway checks the token and passes on `x-user-id`, `x-device-id` and `x-device-kind`. It removes these headers from outside requests first. "Phone" below means `x-device-kind: phone`.
- **Names and values:** as in the [WebSocket contract](websocket.md): `snake_case`, times in milliseconds, unknown fields ignored.
- **Retries:** `POST` requests marked *key* need an `Idempotency-Key` header (a UUID). The same key returns the first result. `PUT`, `DELETE` and the other `POST` requests are safe to repeat as they are.
- **Lists:** `?limit=` (at most 100) and `?after=` with the `next` value of the last answer.
- **Limits:** 20 requests a second for each user, with a burst of 60; 5 a second for each address on `/v1/auth/*` and `/v1/link/*`. Answer: 429 with `Retry-After`.
- **Errors:**

```json
{ "error": { "code": "group_full", "message": "A group can have at most 1,024 members.", "retry_after_ms": 0 } }
```

| Status | Codes used by every service |
|---|---|
| 400 | `invalid` |
| 401 | `unauthenticated` (also sent by the gateway, without a JSON body) |
| 403 | `forbidden`, `phone_only` |
| 404 | `not_found` |
| 409 | `conflict` and the codes named below |
| 429 | `rate_limited` |
| 503 | `unavailable`: try again. For a removal or a block it means "not confirmed yet" |

---

## User service

### Login (no token needed)

| Request | Body | Answer |
|---|---|---|
| `POST /v1/auth/otp` | `phone` (E.164), `install_id` (UUID made at install) | 202 `challenge_id`, `expires_at_ms`, and `demo_code` only for a demo number. 400 `invalid` if no code can be sent to the number. 429 `otp_limit` (3 an hour for the number) or `wait` (this install guessed wrong), with `retry_after_ms` |
| `POST /v1/auth/verify` | `challenge_id`, `install_id`, `code`, `device_name`, `keep_old_phone` | 200 session, see below. 400 `wrong_code` with `tries_left`; 429 `wait`; 410 `expired` |
| `POST /v1/auth/refresh` | Phone: `refresh_token`. Website: cookie `chat_rt`, empty body | 200 session. 401 `session_ended` with `reason`: `logged_out`, `removed`, `account_deleted`, `expired` |
| `POST /v1/link/sessions` | `device_name` | 201 `link_id`, `secret`, `code` (8 characters), `qr` (text for the QR code), `expires_at_ms`. Lasts 3 minutes |
| `GET /v1/link/sessions/{link_id}` | Header `X-Link-Secret`. Waits up to 25 seconds | 200 `state: waiting`, or `state: approved` with the session. 404 when expired |

`keep_old_phone: true`: the new phone wants to copy the chats first. The old phone stays logged in until the [transfer](#history-transfer) is closed. With `false` it is logged out at once.

**Session answer:** `user_id`, `device_id`, `access_token`, `access_expires_at_ms`, `new_user`, `old_phone` (true while the old phone is still logged in), and for phones `refresh_token`. The website gets its tokens as cookies too: `chat_at` (path `/`) and `chat_rt` (path `/v1/auth/refresh`), both `HttpOnly`, `Secure`, `SameSite=Strict`. The website never sees the refresh token in the body.

### Account and devices

| Request | Who | Body | Answer |
|---|---|---|---|
| `POST /v1/auth/logout` | any | | 204. A phone keeps its messages on the server for 30 days |
| `GET /v1/me` | any | | profile, `phone` |
| `PATCH /v1/me` | any | `display_name` (1 to 50 characters), `about` (up to 140), `avatar_file_id` (`null` removes it); each optional | the new profile |
| `GET /v1/users?ids=a,b` | any | up to 100 ids | `profiles`: `user_id`, `display_name`, `about`, `avatar_file_id` |
| `GET /v1/devices` | any | | `devices`: `device_id`, `kind`, `name`, `linked_at_ms`, `last_active_at_ms`, `current` |
| `DELETE /v1/devices/{device_id}` | phone: any device; website: itself | | 204 |
| `POST /v1/link/approve` | phone | `qr` or `code` | 200 `device_id`. 404 `code_expired`; 409 `too_many_devices` (3) |
| `POST /v1/account/delete-code` | phone | | 202 `challenge_id`. Sends an OTP; the login limits apply |
| `DELETE /v1/account` | phone | `challenge_id`, `code` | 204 |

### Blocks and contacts

| Request | Who | Body | Answer |
|---|---|---|---|
| `GET /v1/blocks` | any | | `blocked`: list of `user_id` |
| `PUT /v1/blocks/{user_id}` | any | | 204, sent after PostgreSQL **and** Redis have it |
| `DELETE /v1/blocks/{user_id}` | any | | 204, the same way |
| `POST /v1/contacts/match` | phone | `phones`: up to 1,000 E.164 numbers | `matches`: `phone`, `user_id`, `avatar_file_id`; `checks_left`. 429 `contact_limit` after 5,000 a day. Unknown numbers are neither stored nor logged |

`GET /.well-known/jwks.json` gives the public signing keys. Only the gateway can reach it.

---

## Group service

| Request | Who | Body | Answer |
|---|---|---|---|
| `POST /v1/groups` *key* | any user | `name` (1 to 100 characters), `description` (up to 512), `member_ids` (1 to 1,023) | 201 group. 400 `unknown_user` |
| `GET /v1/groups` | | | `groups`: `group_id`, `name`, `version`, `member_count`, `role` |
| `GET /v1/groups/{id}` | member | | `group_id`, `name`, `description`, `send_policy`, `edit_info_policy`, `add_members_policy`, `version`, `member_count`, `created_at_ms` |
| `GET /v1/groups/{id}/members` | member | up to 1,024 in one answer | `version`, `members`: `user_id`, `role`, `joined_at_ms` (not with `GROUP_SEND_JOIN_TIMES=false`) |
| `PATCH /v1/groups/{id}` | by `edit_info_policy` | `name`, `description` | the new group |
| `PATCH /v1/groups/{id}/policies` | admin | `send_policy`, `edit_info_policy`, `add_members_policy`: `all` or `admins` | the new group |
| `POST /v1/groups/{id}/members` | by `add_members_policy` | `user_ids` (up to 256) | the new group. 409 `group_full` |
| `DELETE /v1/groups/{id}/members/{user_id}` | admin, or the member itself to leave | | 204, sent after PostgreSQL **and** Redis have it |
| `PUT /v1/groups/{id}/members/{user_id}/role` | admin | `role`: `member` or `admin` | 204. 409 `last_admin` |

If the last admin leaves, the member who joined first becomes admin. If the last member leaves, the group is deleted.

---

## Media service

### Files

| Request | Body | Answer |
|---|---|---|
| `POST /v1/media` *key* | `kind` (`photo`, `video`, `voice`, `document`, `avatar`), `size_bytes` (of the encrypted file) | 201 `file_id`, `part_size`, `part_count`. 400 `too_large` |
| `GET /v1/media/{file_id}/parts` | Owner only. Continues an upload | `state`, `uploaded`: part numbers |
| `POST /v1/media/{file_id}/parts` | `parts`: up to 20 numbers | `urls`: `part`, `url`, `size_bytes`. Valid 15 minutes. Upload with `PUT` and exactly that size |
| `POST /v1/media/{file_id}/complete` | | 200 `state: ready`. 409 `parts_missing` with `missing` |
| `GET /v1/media/{file_id}/download` | | `url`, `size_bytes`, `expires_at_ms` (15 minutes). Supports ranges. 410 `gone` |

Sizes: documents 2 GB, videos 100 MB, photos and voice notes 16 MB, profile photos 2 MB. `part_size` is 8 MB, or 16 MB for files over 512 MB.

Knowing a `file_id` is the permission to download: it is random (UUIDv4), and only people who got the message know it. The file is useless without the key in the message. Before forwarding, the app calls `download`; on 410 it uploads its own copy as a new file.

### Asking the phone for an old file

| Request | Who | Body | Answer |
|---|---|---|---|
| `POST /v1/media/requests` | website | `file_id`, `message_id` | 202 `request_id`. 409 `phone_offline`. The phone gets `media.requested` |
| `GET /v1/media/requests/{request_id}` | same user | | `state`: `waiting`, `ready`, `failed`; `file_id` |
| `POST /v1/media/requests/{request_id}/done` | phone | `file_id` of the new upload, or `null` | 204. The website gets `media.ready` |

The phone encrypts the file with the same key, so the message on the website can still open it.

### History transfer

Used for a newly linked website and for a new phone.

| Request | Who | Body | Answer |
|---|---|---|---|
| `POST /v1/transfers` | old phone, for a website | `to_device_id` | 201 `transfer_id`, `state: running` |
| `POST /v1/transfers` | new phone | `to_device_id` empty | 201 `transfer_id`, `qr`, `expires_at_ms` (5 minutes), `state: waiting`. Repeat it for a new QR code |
| `POST /v1/transfers/claim` | old phone | `qr` | 200 `transfer_id`, `state: running` |
| `POST /v1/transfers/{id}/parts` | old phone | `part` (1, 2, 3 ...), `size_bytes` (up to 100 MB) | `url` for `PUT`, valid 15 minutes. 409 `slow_down` when 10 parts wait to be saved |
| `POST /v1/transfers/{id}/parts/{n}/complete` | old phone | | 204 |
| `POST /v1/transfers/{id}/uploaded` | old phone | `parts`: how many in total | 204 |
| `GET /v1/transfers/{id}` | both | | `state`, `parts`: `part`, `state`, `size_bytes`; `total` |
| `GET /v1/transfers/{id}/parts/{n}/download` | new device | | `url` |
| `POST /v1/transfers/{id}/parts/{n}/saved` | new device | | 204. The server deletes the part |
| `POST /v1/transfers/{id}/finish` | new device | `skipped`: true to stop early | 204. 409 `not_finished` if parts are missing and `skipped` is false |

`transfer.update` frames only say that something changed. The app can always ask with `GET /v1/transfers/{id}`, so a lost frame does not stop the transfer. What is inside a part is agreed between the apps; the server does not read it and deletes it once it is saved.

---

## Notification service

| Request | Who | Body | Answer |
|---|---|---|---|
| `PUT /v1/push/token` | phone | `platform` (`android`, `ios`), `token`, `voip_token`, `hide_text` | 204 |
| `DELETE /v1/push/token` | phone | | 204 |
| `GET /v1/mutes` | any | | `mutes`: `chat`, `muted_until_ms` (-1: always) |
| `PUT /v1/mutes/{kind}/{chat_id}` | any | `for`: `8h`, `1w` or `always` | 200 `muted_until_ms` |
| `DELETE /v1/mutes/{kind}/{chat_id}` | any | | 204 |

`kind` is `direct` or `group`.

---

## Call service

| Request | Who | Answer |
|---|---|---|
| `GET /v1/calls/active?group_id=` | member | `call`: `call_id`, `caller_id`, `video`, `participants`; or `null` |
| `GET /v1/calls/{call_id}/access` | a person in the call | new `access`, when the old one is about to expire |

LiveKit calls `POST /internal/livekit/webhook` on the Call service directly. The gateway does not pass it on.

---

## Not here on purpose

- Sending and receiving messages, presence and call control: [WebSocket](websocket.md).
- Listing conversations, opening history and search: the app's own database.
- GIF search: the app calls GIPHY with its own key.
