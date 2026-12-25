# Notification service

Sends pushes to phones that are not connected, and keeps push tokens and mutes. It works from its own queue, so a slow push provider never slows down chat.

**APIs:** the [Notification part of the HTTP contract](../contracts/http-api.md#notification-service). No gRPC.
**Data:** PostgreSQL [`notification_db`](../contracts/storage.md#6-notification_db); Redis `notif:seen:*`.
**Kafka:** reads `notify.push`, `notify.calls`, `user.events`. Sends `failed.notification`.

```go
type Push struct {
	Token, Tag, Thread string        // Tag replaces an older push; Thread groups by chat
	Title, Body        string        // empty for silent pushes
	Data               map[string]string
	Kind               PushKind      // Alert, Silent, Ring
	Expires            time.Time
}
type Sender interface { Send(ctx context.Context, p Push) error }   // ErrBadToken, ErrTryLater

// fcm.Sender: HTTP v1 with a service account. apns.Sender: HTTP/2 with an ES256 token.
// Both take a base URL and are tested against httptest servers.
// devpush.Sender: keeps the last 100 pushes; the admin port shows them. Only with APP_ENV=dev.
```

## Flows

**A push command**

1. Drop it if it has expired.
2. Claim `notif:seen:{event_id}` with a random claim id, in one script. Already `sent`: finished. Claimed by someone else: wait and look again, because another server may have died with it. A claim lasts 60 seconds, or 12 if the command expires within 60 seconds, as a ring does. Before each try it is renewed; if another server has the event by then, this one stops. One try takes at most 7 seconds, so a slow server never loses its claim in the middle of one.
3. For `message`: drop it if the chat is muted. Rings and missed calls ignore mutes.
4. Load the phone tokens of the user. None: finished.
5. Build the push, see below. Names come from `UserService.GetProfiles` and `GroupService.GetGroupNames`, cached for 10 minutes. If they do not answer, a general title is used.
6. Send. Bad token: delete it. Try later: wait and repeat, at most 3 times, then `failed.notification`.
7. Set `notif:seen` to `sent` for 24 hours.

If the server stops between 6 and 7, the push is sent twice, with the same tag: the phone shows it once.

| Command | Push |
|---|---|
| `message` | Alert. Tag = message id, thread = chat. With `hide_text`: "New message" |
| `retract` | Silent, data `retract` with the message id. The app removes the text |
| `dismiss` | Silent, data `dismiss` with the chat and time |
| `missed_call` | Alert, thread = chat |
| `ring` | Android: high priority data. iPhone: VoIP push with `voip_token`. Expires with the ringing time |
| `stop_ring` | Android: high priority data. iPhone: silent push |

The data always has the ids of the chat and sender, so that the app can show the name from the user's own contacts.

**Order:** commands for one user are handled in order, so a `retract` never overtakes its message.

**A server dies with a ring:** Kafka gives its calls to another server after 10 seconds (the session timeout of `notification-calls`; the other consumers use 45), and the claim ends after 12. About 30 of the 45 seconds of ringing are left.

**Mute:** save it with a higher `version`, then `Chat.Append` a `chat_settings` entry for the user's devices, with the entry id UUIDv5(user, chat, version). A job sends rows with `synced_version < version` every 5 seconds.

**Token:** a phone sets its token at each start. The same token on another device row is removed there first, because the phone was logged in again.

**Logged out, removed, deleted:** the access token still works for some minutes, so `user.events` also notes the device or user in `removed_logins`. Such a device gets 401 `unauthenticated` when it saves a token, and a deleted user also when they mute a chat. Both sides first take a lock for the user (`pg_advisory_xact_lock`). So the request either finds the note, or has finished and the removal deletes what it saved. A job deletes notes after 2 hours, every 10 minutes: an access token lives for at most 1 hour (`ACCESS_TOKEN_TTL`), and 1 hour is margin. The time starts when the event is handled, so a late event is covered too: a token saved before it is deleted by it.

## Goroutines

Two consumers, each with 64 lanes by user; the mute job; the cleanup job; HTTP server. Calls have their own consumer, so messages cannot delay ringing.

## Failures

| What | Effect |
|---|---|
| FCM or APNs down | The breaker opens; commands wait in Kafka until they expire. The message arrives when the app opens |
| PostgreSQL down | The consumers wait |
| Redis down | Sends without the check; the tag still replaces repeats |

## Configuration

`PUSH_SENDER` `dev` or `real`, `FCM_BASE_URL`, `FCM_CREDENTIALS_FILE`, `APNS_BASE_URL`, `APNS_KEY_FILE`, `APNS_KEY_ID`, `APNS_TEAM_ID`, `APNS_TOPIC`.

## Metrics

`push_sent_total{platform,kind,result}`, `push_seconds`, `push_dropped_total{reason}`, `push_age_seconds`, `push_bad_tokens_total`.

## Tests

- The same command twice, and at once: one push.
- Muted, mute just ended, always; ring while muted.
- `retract` right after `message`: this order at the sender.
- Fake FCM and APNs servers: success, bad token, 429 with `Retry-After`, 500, timeout. The request body is compared with a golden file.
- A server dies while it sends a ring: another one sends it within the ringing time. A slow server keeps its claim.
- A removed phone saves its token: before the event, after it, and at the same moment. It never gets a push.
- No log line contains preview text or a token.

## Build steps

1. Migrations, tokens, mutes.
2. Consumer with the dev sender.
3. Dismiss, retract, calls.
4. FCM and APNs senders with fake servers.
5. Mute entries through Chat, `user.events`.
