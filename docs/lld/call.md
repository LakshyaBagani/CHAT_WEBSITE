# Call service

Ringing, answering, call passes and missed calls. Audio and video go directly between devices, or through coturn or LiveKit.

**APIs:** `CallService` (`proto/call/v1/call.proto`), called by Connection; the [Call part of the HTTP contract](../contracts/http-api.md#call-service); the LiveKit webhook.
**Data:** Redis `call:*`. Reads `acl:user:*`, `acl:group:*`.
**Kafka:** sends `notify.calls`, `failed.call`. Reads `group.events`.

```go
type Rooms interface {            // LiveKit
	Ensure(ctx context.Context, id CallID, maxPeople int) error
	Token(id CallID, u UserID, ttl time.Duration) (string, error)
	Remove(ctx context.Context, id CallID, u UserID) error
}
```

## States

`ringing` → `active` → `ended`, or `ringing` → `ending` → `ended` (no answer, declined, cancelled). Every step is a Lua script that checks the old state, so two servers or two devices cannot both win.

## Direct call

1. **Start.** Check both `acl:user` entries. You blocked them, or the account does not exist: `not_allowed`. They blocked you: go on with `blocked`, but ring nobody. Create `call:{id}` and a timer 45 seconds ahead in `call:timers`. If the same id exists, give the same answer.
2. Send `call.incoming` to all devices of the other person. If no phone was reached, send a `ring` push.
3. A device reports `call.ringing`; the caller sees it.
4. **Accept.** The first wins. Its answer has the caller's device as `peer`, and TURN access. The caller gets `call.accepted`; the other devices get `call.stopped` with `answered_elsewhere`; `stop_ring` is pushed.
5. The caller sends its offer with `call.signal`; the two devices exchange signals. Only these two devices may signal in this call.
6. **Decline** by any device stops all of them. **Hangup** ends the call for both.

The offer is made after the answer, because only then is the right device known.

## Group call

1. **Start.** The caller must be a member. If `call:group:{group}` names a running call: `already_running` with its id. Otherwise create the room in LiveKit for at most 32 people.
2. Up to 32 members: ring everyone else as above. More: `call.available` to all connected members. Members who open the group later ask `GET /v1/calls/active`.
3. **Accept** and **Join** check membership and give a LiveKit token (valid 10 minutes, only for joining; the identity is the user id, so a second device replaces the first). 32 people already: `full`. LiveKit enforces the same limit.
4. The webhook `participant_joined`, `participant_left` and `room_finished` keep the list. When the room is finished, the call ends and `call.available` with `active: false` is sent.
5. A member removed from the group (`group.events`) is taken out of the room.

**The media server fails:** the app shows "Reconnecting" and calls `call.join` again. `Ensure` creates the room on a running server.

## Timers and missed calls

Every server looks at `call:timers` each second. For a due `ringing` call:

1. Script: `ringing` → `ending`, and move the timer 10 seconds ahead.
2. Send `call.stopped` with `no_answer`, and `stop_ring`.
3. `Chat.Append` a `missed_call` for each person who did not answer, with the entry id UUIDv5(call id, user id). Not if `blocked`, and not for groups that did not ring.
4. Script: `ending` → `ended`, and remove the timer.

If the server stops in between, another one sees the timer again and repeats steps 2 to 4. The entry id prevents a second missed call. Chat sends the push for it. A call cancelled by the caller goes through the same steps, with reason `cancelled`.

A group call that rang goes to `active` at the first join. At the end of the ringing time, those who did not join get a missed call.

In a direct call, `no_answer`, `cancelled` and `busy` give a missed call; `declined` does not.

## Access

- **TURN:** user name `<expiry>:<user id>`, password HMAC-SHA1 with the secret shared with coturn (its REST rule). Valid 1 hour, renewed over HTTP.
- **LiveKit:** a token signed with the API key.
- **Webhook:** its signature is checked with the same key.

## Failures

| What | Effect |
|---|---|
| Call or Redis down | No new calls. Running direct calls go on. Chat is not affected |
| Kafka down | Closed apps do not ring; open ones do |
| Chat down | The missed call is tried again with the timer |
| coturn down | Only calls that need the relay fail |

## Configuration

`RING_FOR` `45s`, `TURN_URLS`, `TURN_SECRET`, `LIVEKIT_URL` (inside), `LIVEKIT_PUBLIC_URL` `ws://localhost:17880`, `LIVEKIT_API_KEY`, `LIVEKIT_API_SECRET`, `MAX_CALL_PEOPLE` `32`, `MAX_RING_MEMBERS` `32`.

## Metrics

`call_started_total{kind}`, `call_ended_total{kind,reason}`, `call_answer_seconds`, `call_active{kind}`, `call_timer_late_seconds`.

## Tests

- Two devices accept at once: one wins. Accept and timeout at once: one result.
- Blocked caller: rings, stops with `no_answer`, no missed call.
- Stop after each step of the timer: one missed call.
- 32 and 33 members, 32 and 33 people.
- Same `call_id` started twice.
- TURN password against the coturn container; LiveKit join in the end-to-end test.

## Build steps

1. State scripts with real Redis tests.
2. Direct call with a fake Connection.
3. Timers, missed calls, pushes.
4. TURN access.
5. Group calls, LiveKit, webhook.
6. `group.events`.
