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
2. `SET notif:seen:{event_id} claimed NX EX 60`. Already `sent`: finished. Already `claimed`: wait and look again, because another server may have died with it.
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

**Mute:** save it with a higher `version`, then `Chat.Append` a `chat_settings` entry for the user's devices, with the entry id UUIDv5(user, chat, version). A job sends rows with `synced_version < version` every 5 seconds.

**Token:** a phone sets its token at each start. The same token on another device row is removed there first, because the phone was logged in again.

## Goroutines

Two consumers, each with 64 lanes by user; the mute job; HTTP server. Calls have their own consumer, so messages cannot delay ringing.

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
- No log line contains preview text or a token.

## Build steps

1. Migrations, tokens, mutes.
2. Consumer with the dev sender.
3. Dismiss, retract, calls.
4. FCM and APNs senders with fake servers.
5. Mute entries through Chat, `user.events`.
