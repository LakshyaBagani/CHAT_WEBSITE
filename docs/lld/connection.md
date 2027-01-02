# Connection service

Holds the WebSockets, turns JSON frames into gRPC calls and events into frames. It has no chat rules, so it rarely changes and rarely restarts.

**APIs:** the [WebSocket contract](../contracts/websocket.md); `ConnectionService` (`proto/connection/v1/connection.proto`).
**Data:** Redis `conn:user:*`, `rl:msg:*`.
**Kafka:** reads `user.events`. Sends `failed.connection`.

## Types

```go
type Conn struct {            // one device
	id     ConnID
	user   UserID
	device DeviceID
	kind   DeviceKind
	out    chan frame         // 256; only the writer reads it
	chat   chan inFrame       // 64; msg.*, log.*, chat.* in order
	light  chan inFrame       // 32; presence, typing, calls
	expiry atomic.Int64       // of the access token
}

type Registry struct {        // connections of this server, one mutex
	// byID map[ConnID]*Conn, byDevice map[DeviceID]*Conn
}
```

`msg.send` must stay in order, so it has one lane. Calls and typing have another, so a slow chat shard does not delay ringing.

## Flows

**Connect**

1. Check `Origin` for the website, and the limit of connections for this server. Accept the WebSocket.
2. Wait up to 5 seconds for `hello`.
3. Register the connection locally. Write the route to Redis with a script that returns the old value. If there was another connection, call `CloseDevice(replaced)` on its server.
4. Answer `welcome`.
5. `Chat.Attach` with the route and `saved_seq`, tried until it works, 200 ms up to 5 s apart. `PERMISSION_DENIED`: close with 4403 `logged_out`; if the device was removed the app learns the exact reason from its next refresh. `NOT_FOUND`: go on trying for 30 seconds, then close with 4403.
6. If `app_open`, `Presence.SetAppState`.

The route is written before `Attach`, so Chat can find the device either way.

**A frame from the app:** the reader decodes it and puts it into its lane. If the lane is full, it answers `error busy` at once and does not run the frame. A later message is then refused with `prev_missing`, so the order holds.

**`msg.send`:** check the shape and size, then the message limit, then call `Chat.Send` on the master for the receiver (direct) or the sender (group). Up to 3 tries, waiting for a new master in between. Answer `msg.ack`, `msg.reject` or `error unavailable`.

**`log.ack`:** forward the highest number, at most every 200 ms. No answer to the app. If the call fails, it is dropped: Chat sends the entries again after 30 seconds and the app confirms again. The end of the connection does not stop the call, and an ack that still waits then goes out before `Detach`. Otherwise the senders would see no second tick until the app comes back.

**An event from another service:** `Push` finds the connection by id and puts the frame into `out` without waiting. If `out` is full: presence and typing are dropped; for anything else the connection is closed with 4429, and Chat sends the rest after the reconnect.

**`Send`** (for Presence, Call, Media): read `conn:user` for all targets in one pipeline, group them by server, and call `Push` there. The result names the devices that were reached.

**Every 30 seconds:** write all routes again, in pipelines of 500. A script reports which ones were missing. For those, call `Attach` again. Send `Presence.Refresh`. Close connections whose token has expired (4401).

**New master for a shard, or a new ring:** `Attach` again for the affected devices, at a random moment within 2 seconds.

**`user.events`:** one consumer group for all servers. The server that gets the event reads the route and calls `CloseDevice` on the right one.

**Close:** remove the connection from the registry by its id, delete the route only if it still names this connection, then call `Detach` and `SetAppState(open: false)`.

**Shutdown:** stop accepting, close all sockets with 1001 spread over 10 seconds, delete the routes, stop.

## Message limit

60 messages a minute for each user, on all devices together: a GCRA script on `rl:msg:{user}`, with a burst of 20. Every `msg.send` frame counts, also a repeated one. If Redis does not answer, a limiter in memory for each connection is used (fail open): this protects against spam, not against access.

## Goroutines

Four for each connection, in one `errgroup`: reader, writer (also sends pings), chat lane, light lane. The first one to end closes the socket and stops the others. For the server: refresher, master watcher, `user.events` consumer, gRPC and HTTP servers; all started and awaited by `main`.

A blocked lane never stops the reader, so pongs are always read.

## Failures

| What | Effect |
|---|---|
| Chat down | `error unavailable`; calls and typing go on. Each shard has two breakers: one for `Send`, one for all other calls |
| Presence or Call down | Only those frames fail |
| Redis down | New connections work; `Attach` carries the route. `Send` cannot find devices until it is back |
| This server dies | Devices reconnect elsewhere; routes end after 90 seconds, or when replaced |

## Configuration

`CONN_MAX` `20000`, `CONN_SEND_QUEUE` `256`, `CONN_PING_EVERY` `25s`, `CONN_PONG_WAIT` `10s`, `CONN_WRITE_TIMEOUT` `5s`, `MESSAGES_PER_MINUTE` `60`, `ALLOWED_ORIGINS` (list), `ZOOKEEPER_SERVERS`, `JWKS_URL` (public keys of User, to check the token in `auth.refresh`).

## Metrics

`conn_open{kind}`, `conn_opened_total`, `conn_closed_total{code}`, `conn_frames_total{direction,type}`, `conn_frame_seconds{type}`, `conn_queue_full_total{queue}`, `conn_attach_failed_total`, `conn_rate_limited_total`.

## Tests

- Fake socket: order, one writer, slow client closed with 4429 while others go on, no goroutine left after a close (`synctest`).
- Old connection closes after the new one is registered: the new route stays.
- A golden JSON file for every frame type, both directions, compared with the contract.
- Fuzz the frame decoder.
- Redis emptied: routes return and `Attach` is called for each device.
- Token ends without `auth.refresh`: 4401. Token of another user in `auth.refresh`: `error forbidden`.

## Build steps

1. Frame types and JSON, with golden files.
2. `Conn` with a fake socket, then with `coder/websocket`.
3. Registry, `hello`, `welcome`, routes in Redis.
4. `Push`, `Send`, `CloseDevice`.
5. Chat frames with a fake Chat; message limit.
6. Presence and call frames.
7. Refresher, shard changes, `user.events`, shutdown.
