# Presence service

Online, last seen and typing. Updates go only to people who have that chat open. Nothing here is important enough to wait for.

**APIs:** `PresenceService` (`proto/presence/v1/presence.proto`), called by Connection.
**Data:** Redis `pres:*`. Reads `acl:user:*`, `acl:group:*`.
**Kafka:** reads `user.events`. Sends `failed.presence`.

## Flows

**App opened or closed** (`SetAppState`): one Lua script on `pres:open:{user}`.

- Open: set `<device>` = `<conn id>|<expires>`.
- Close: remove the device only if the connection id is the same, so that a late close does not undo a new open. If no open device is left, write `pres:seen:{user}`.
- The script says whether the user went from offline to online or back. Only then is `presence.update` sent.

**Who gets it:** `pres:watch:d:{user}` holds the devices that have this chat open. Leave out expired ones, and people the user has blocked. `Connection.Send` to the rest.

**Watch**

1. Direct chat: is the user active, and has the other person blocked them? Group: is the user a member? Otherwise `allowed: false`. When blocked, answer `allowed: true` without `current`, so that a block is not revealed.
2. Remove the device from the chat it watched before (`pres:watching:{device}`), and add it to the new one.
3. Direct chat: answer with the current state.

**Typing**

1. Direct chat: send to the other person's devices that watch the chat with this user, unless either has blocked the other.
2. Group: the sender must be a member. Read the watchers of the group, leave out those who are no longer members and the sender, and send.
3. Nothing is saved. If more than 1,000 typing calls run at once, new ones are dropped.

**Refresh, every 30 seconds:** extend the devices and watches in the request. For each watched direct chat, send the current state again. This corrects anything that was lost, for example when a Connection server died without closing.

**Reading the state:** online if any device in `pres:open` has not expired. If all have expired without a close, last seen is the latest expiry minus 90 seconds.

## Goroutines

Only the gRPC and Kafka servers. Sends run inside the request, with a limit of 32 at once.

## Failures

| What | Effect |
|---|---|
| Redis down or emptied | No updates. Comes back with the next refresh |
| Connection down | Updates are lost; the next refresh sends them |
| Presence down | Chats work; the header shows nothing |

## Configuration

`PRESENCE_TTL` `90s`, `TYPING_MAX_IN_FLIGHT` `1000`.

## Metrics

`presence_updates_total{kind}`, `presence_dropped_total{reason}`, `presence_watchers`.

## Tests

- Two devices: closing one keeps the user online.
- Reconnect: open (new), then close (old): still online.
- Expired without a close, with a fake clock.
- Watching a second chat stops the first.
- Removed member gets no typing. Blocked person gets no online state.

## Build steps

1. Lua scripts with real Redis tests.
2. `SetAppState`, `Watch`, `Unwatch` with a fake Connection.
3. Typing, refresh.
4. `user.events`.
